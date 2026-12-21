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
using System.IO;
using System.Linq;
using System.Net;
using System.Net.NetworkInformation;
using System.Net.Sockets;
using System.Reflection;
using System.Runtime.Versioning;
using System.Security.Cryptography;
using System.Security.Principal;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Hosting;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

public static partial class DarlingCliCommands
{
    /* ───────────────────── --enable-collector / --disable-collector (#3752) ───────────────────── */

    /// <summary>What the collector toggle verbs print when their arguments do not parse or name no known collector.
    /// It goes to STDOUT (#2097, as <see cref="AddServerUsageText"/>), while the one-line refusal goes to STDERR for scripts.
    /// It ends with the collector list, because the commonest cause is a misspelled name.</summary>
    public static string CollectorToggleUsageText() =>
        "Usage:" + Environment.NewLine +
        "  " + OperatorVerbForm.EntryPointHere() + " --enable-collector <collector> [--server <server>] [--config <path to darling.json>]" + Environment.NewLine +
        "  " + OperatorVerbForm.EntryPointHere() + " --disable-collector <collector> [--server <server>] [--config <path to darling.json>]" + Environment.NewLine +
        Environment.NewLine +
        "<collector> is a collector name as collection health reports it (long_query_completions, wait_stats, ...)." + Environment.NewLine +
        "Without --server the change is FLEET-WIDE (the schedule row with no server); --server <server> writes that" + Environment.NewLine +
        "server's own row instead (its display name or storage name, as the Viewer and the MCP tools show it)." + Environment.NewLine +
        "Only the enabled flag is written; a frequency or retention override already on the row is kept." + Environment.NewLine +
        Environment.NewLine +
        "Known collectors (\"ships OFF\" = opt-in, like long_query_completions, whose enabling creates its Extended Events session on the monitored servers (on Azure SQL Database, in each monitored database) and whose disabling drops it):" + Environment.NewLine +
        KnownCollectorsText();

    /// <summary>The collector names the verbs accept: <see cref="CollectorScheduleDefaults.All"/>'s keys, sorted and wrapped into a paragraph.
    /// The opt-in ones are tagged, since they are the reason the verb exists. Pure.</summary>
    internal static string KnownCollectorsText() => KnownCollectorsText(null);

    /// <summary>
    /// <see cref="KnownCollectorsText()"/> over the collectors <paramref name="include"/> keeps (all of them when it is null), so
    /// <see cref="CollectorRunAtUsageText"/> lists only the ones a run time can be set on. Pure.
    /// </summary>
    internal static string KnownCollectorsText(Func<string, CollectorScheduleDefaults.Entry, bool>? include)
    {
        var names = CollectorScheduleDefaults.All
            .Where(kv => include is null || include(kv.Key, kv.Value))
            .OrderBy(kv => kv.Key, StringComparer.Ordinal)
            .Select(kv => kv.Value.DefaultEnabled ? kv.Key : kv.Key + " (ships OFF)")
            .ToList();

        var lines = new List<string>();
        var current = new System.Text.StringBuilder();
        foreach (var name in names)
        {
            if (current.Length > 0 && current.Length + name.Length + 2 > 100)
            {
                lines.Add("  " + current.ToString().TrimEnd(',', ' '));
                current.Clear();
            }

            current.Append(name).Append(", ");
        }

        if (current.Length > 0)
        {
            lines.Add("  " + current.ToString().TrimEnd(',', ' '));
        }

        return string.Join(Environment.NewLine, lines);
    }

    /// <summary>The dictionary's OWN spelling of a collector name the operator typed, or null when none matches.
    /// <see cref="CollectorScheduleDefaults.All"/> and <c>StoreConfigProvider.ResolveSchedule</c> look names up case-insensitively,
    /// but the store's two partial unique indexes on <c>config_collector_schedules</c> compare <c>collector_name</c> exactly, so <c>Wait_Stats</c> and <c>wait_stats</c> would be TWO fleet rows.
    /// Writing the canonical key makes the CLI's row the Viewer's row. Pure.</summary>
    internal static string? CanonicalCollectorName(string? typed)
    {
        if (string.IsNullOrWhiteSpace(typed))
        {
            return null;
        }

        var wanted = typed.Trim();
        foreach (var key in CollectorScheduleDefaults.All.Keys)
        {
            if (string.Equals(key, wanted, StringComparison.OrdinalIgnoreCase))
            {
                return key;
            }
        }

        return null;
    }

    /// <summary>Parses the toggle verbs' trailing arguments strictly (#1581): exactly one bare argument (the collector name), and <c>--server &lt;name&gt;</c> and <c>--config &lt;path&gt;</c> each taking a value.
    /// Any other '-' argument is refused, so a typo'd flag is not taken as a collector name and a bare <c>--server</c> does not swallow the next flag. Pure.</summary>
    /// <param name="verb">The verb as typed (for the messages).</param>
    /// <param name="rest">The arguments AFTER the verb itself.</param>
    public static bool TryParseCollectorToggleArgs(
        string verb, string[] rest, out string? collectorName, out string? serverName, out string? configPath, out string? errorMessage)
    {
        collectorName = null;
        serverName = null;
        configPath = null;
        errorMessage = null;

        for (var i = 0; i < rest.Length; i++)
        {
            var arg = rest[i];
            if (string.Equals(arg, "--server", StringComparison.OrdinalIgnoreCase))
            {
                if (i + 1 >= rest.Length || rest[i + 1].StartsWith('-'))
                {
                    errorMessage = $"--server needs a server name: {verb} <collector> --server <display name or storage name>";
                    return false;
                }

                serverName = rest[++i];
                continue;
            }

            if (string.Equals(arg, "--config", StringComparison.OrdinalIgnoreCase))
            {
                if (i + 1 >= rest.Length || rest[i + 1].StartsWith('-'))
                {
                    errorMessage = $"--config needs a path: {verb} <collector> --config <path to darling.json>";
                    return false;
                }

                configPath = rest[++i];
                continue;
            }

            if (arg.StartsWith('-'))
            {
                errorMessage = $"Unknown option for {verb}: {arg}";
                return false;
            }

            if (collectorName is not null)
            {
                errorMessage = $"{verb} takes ONE collector name; got '{collectorName}' and '{arg}'.";
                return false;
            }

            collectorName = arg;
        }

        if (string.IsNullOrWhiteSpace(collectorName))
        {
            errorMessage = $"{verb} needs a collector name.";
            return false;
        }

        return true;
    }

    /// <summary>The store command the verb stands in for: the <c>enable_collector</c> / <c>disable_collector</c> row the command plane (<c>config.config_command</c>, #1262) carries for the same request, minus the queue.
    /// <c>CommandId</c> is 0 because no row exists, and <c>RequestedBy</c> names the surface.
    /// Internal so a pin can hold it to the shape <see cref="DarlingCommandExecutor.ResolvePlan"/>'s own tests feed.</summary>
    internal static ClaimedCommand BuildCollectorToggleCommand(bool enable, string collectorName, int? serverId) =>
        new(
            CommandId: 0,
            CommandType: enable ? "enable_collector" : "disable_collector",
            TargetServerId: serverId,
            ArgsJson: JsonSerializer.Serialize(new { collector_name = collectorName }),
            RequestedBy: "cli");

    /// <summary>The plan the verb executes: <see cref="DarlingCommandExecutor.ResolvePlan"/> over <see cref="BuildCollectorToggleCommand"/>, nothing else.
    /// The SQL, its parameters, the success status and the "unknown collector" refusal are the executor's, and a test holds this equal to the executor's plan. Pure.</summary>
    internal static CommandPlan PlanCollectorToggle(bool enable, string collectorName, int? serverId) =>
        DarlingCommandExecutor.ResolvePlan(BuildCollectorToggleCommand(enable, collectorName, serverId));

    /// <summary>The read-back after the write: every override row for the collector, both scopes, each per-server row labelled from the registry
    /// (display name, else storage name, else the id for a server that never connected). Matched on <c>lower()</c> as the runner's <c>ResolveSchedule</c> matches,
    /// so what prints is what the service resolves, including a mixed-case row an older writer left. Schema-qualified, so it does not depend on search_path.
    /// $1 collector_name. Internal const so Darling.Tests can pin the dialect.</summary>
    internal const string CollectorScheduleReadbackSql = @"
SELECT cs.server_id, cs.collector_name, cs.frequency_minutes, cs.retention_days, cs.enabled, cs.databases,
       COALESCE(s.display_name, s.server_name) AS server_label, s.server_name
FROM config.config_collector_schedules cs
LEFT JOIN collect.servers s ON s.server_id = cs.server_id
WHERE ($1::text IS NULL OR lower(cs.collector_name) = lower($1))
ORDER BY cs.server_id NULLS FIRST, server_label, cs.server_id";

    /// <summary>One <c>config_collector_schedules</c> row as the verb reads it back: the service's
    /// <see cref="ScheduleOverride"/> columns plus the registry label the operator knows the server by, and the storage name
    /// (<c>ServerName</c>) the server resolver accepts, which the label ("Display (Storage)") is not.</summary>
    internal sealed record CollectorScheduleReadbackRow(
        int? ServerId, string CollectorName, int? FrequencyMinutes, int? RetentionDays, bool? Enabled,
        IReadOnlyList<string>? Databases, string? ServerLabel, string? ServerName = null);

    internal static async Task<List<CollectorScheduleReadbackRow>> ReadCollectorScheduleRowsAsync(
        NpgsqlDataSource postgres, string? collectorName, CancellationToken cancellationToken)
    {
        var rows = new List<CollectorScheduleReadbackRow>();
        /* The deadline is written ON the construction, as every CLI store command in this file writes it: the
           #2874 straggler census counts this file's sites and reads the initializer from the construction span,
           so a deadline assigned a statement later would be a site it cannot certify. */
        await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
        await using var command = new NpgsqlCommand(CollectorScheduleReadbackSql, connection) { CommandTimeout = ServiceCommandDeadlines.CliStoreReadSeconds };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, Value = (object?)collectorName ?? DBNull.Value });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new CollectorScheduleReadbackRow(
                reader.IsDBNull(0) ? null : reader.GetInt32(0),
                reader.GetString(1),
                reader.IsDBNull(2) ? null : reader.GetInt32(2),
                reader.IsDBNull(3) ? null : reader.GetInt32(3),
                reader.IsDBNull(4) ? null : reader.GetBoolean(4),
                /* V125 (#3477): NULL and an empty array are different readings — keep both, as the service's
                   ReadScheduleOverridesAsync does, so the printout says which one the row carries. */
                reader.IsDBNull(5) ? null : reader.GetFieldValue<string[]>(5),
                reader.IsDBNull(6) ? null : reader.GetString(6),
                reader.IsDBNull(7) ? null : reader.GetString(7)));
        }

        return rows;
    }

    /// <summary>The read-back of the collector's run times (#4938): the <c>config.config_collector_run_times</c> rows for the collector, both scopes, labelled like <see cref="CollectorScheduleReadbackSql"/>.
    /// Its own read, because a run time is not a column of the schedule rows (the viewer's schedule Save deletes and re-inserts those).
    /// Matched on <c>lower()</c> and schema-qualified, so a 42P01 from it can only mean this table is missing. $1 collector_name. Internal const so Darling.Tests can pin the dialect.</summary>
    internal const string CollectorRunTimeReadbackSql = @"
SELECT rt.server_id, rt.collector_name, rt.run_at_minute, COALESCE(s.display_name, s.server_name) AS server_label
FROM config.config_collector_run_times rt
LEFT JOIN collect.servers s ON s.server_id = rt.server_id
WHERE ($1::text IS NULL OR lower(rt.collector_name) = lower($1))
ORDER BY rt.server_id NULLS FIRST, server_label, rt.server_id";

    /// <summary>One <c>config_collector_run_times</c> row as the verb reads it back, with the registry label the operator knows
    /// the server by. <see cref="RunAtMinute"/> is minutes after midnight on the server's clock, or -1 on a server row for
    /// "no fixed time on this server".</summary>
    internal sealed record CollectorRunTimeReadbackRow(int? ServerId, string CollectorName, int RunAtMinute, string? ServerLabel);

    /// <summary>Reads the collector's run-time rows (#4938). A store not yet migrated to V160 has no such table, which is "no run times" and not a failure:
    /// the toggle verbs work against a store older than the binary, so their read-back must not fail after a successful write.
    /// The state code is matched, not the message text, because lc_messages is not always English. Any other failure propagates.</summary>
    internal static async Task<List<CollectorRunTimeReadbackRow>> ReadCollectorRunTimeRowsAsync(
        NpgsqlDataSource postgres, string? collectorName, CancellationToken cancellationToken)
    {
        var rows = new List<CollectorRunTimeReadbackRow>();
        try
        {
            await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
            await using var command = new NpgsqlCommand(CollectorRunTimeReadbackSql, connection) { CommandTimeout = ServiceCommandDeadlines.CliStoreReadSeconds };
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, Value = (object?)collectorName ?? DBNull.Value });
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                rows.Add(new CollectorRunTimeReadbackRow(
                    reader.IsDBNull(0) ? null : reader.GetInt32(0),
                    reader.GetString(1),
                    reader.GetInt16(2),
                    reader.IsDBNull(3) ? null : reader.GetString(3)));
            }
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.UndefinedTable)
        {
            return new List<CollectorRunTimeReadbackRow>();
        }

        return rows;
    }

    /// <summary>Renders the read-back as operator lines: the code default first (so "(default)" in a row has a number beside it), one line per override row,
    /// then one per run-time row (#4938). PURE, like <see cref="FormatProbeLine"/>.</summary>
    internal static IReadOnlyList<string> FormatCollectorScheduleRows(
        string collectorName, IReadOnlyList<CollectorScheduleReadbackRow> rows, IReadOnlyList<CollectorRunTimeReadbackRow>? runTimes = null,
        IReadOnlySet<string>? gatedRawRelations = null, bool gatedRawUnreadable = false)
    {
        var lines = new List<string>();
        var entry = CollectorScheduleDefaults.All.TryGetValue(collectorName, out var e) ? e : null;
        var defaultText = entry is null
            ? "no code default"
            : string.Format(
                CultureInfo.InvariantCulture,
                "code default: {0}, {1}-day retention, ships {2}",
                DescribeFrequency(entry.FrequencyMinutes),
                entry.RetentionDays,
                entry.DefaultEnabled ? "ON" : "OFF");
        lines.Add($"Schedule override rows in the store for {collectorName} ({defaultText}):");

        if (rows.Count == 0)
        {
            lines.Add("  (none — the code default applies everywhere)");
            AppendRunTimeLines(lines, collectorName, runTimes);
            return lines;
        }

        var rawFigureUnreadable = false;
        foreach (var row in rows)
        {
            var scope = DescribeReadbackScope(row.ServerId, row.ServerLabel);
            var frequency = row.FrequencyMinutes is int f ? DescribeFrequency(f) : "(default)";
            var retention = row.RetentionDays is int r ? string.Format(CultureInfo.InvariantCulture, "{0} days", r) : "(default)";
            /* #11043: a stored fleet retention under the baseline window is what the purge raises, so the line says the days the store keeps.
               A row above the ten-year cap (the store's cap constraint is NOT VALID, so one stored before it can still exist) is what the
               purge lowers, so the reason is the cap, not the baselines. */
            if (row.ServerId is null && row.RetentionDays is int stored
                && DarlingRetention.EffectivePurgeRetentionDays(row.CollectorName, stored) is var kept && kept != stored)
            {
                retention += CollectorScheduleBounds.RetentionFloorDays(row.CollectorName) > stored
                    ? string.Format(CultureInfo.InvariantCulture, " (the purge keeps {0} days: the anomaly baselines read that many)", kept)
                    : string.Format(CultureInfo.InvariantCulture, " (the purge keeps {0} days, the most it keeps)", kept);
            }

            /* #11043: on a TimescaleDB store the gated raw purge, not the schedule, ages out the raw rows of a collector that writes a raw
               relation, so a fleet row says the raw days apart from the retention. Their rollups follow the store's own rollup policy, not
               the retention, so the line says nothing about the rollups. */
            if (row.ServerId is null && gatedRawRelations is not null && DarlingRetention.RawKeptDays(row.CollectorName, gatedRawRelations) is int rawKept)
            {
                retention += string.Format(CultureInfo.InvariantCulture, " (raw rows: {0} days on this TimescaleDB store, whatever the retention says)", rawKept);
            }

            rawFigureUnreadable |= row.ServerId is null && gatedRawUnreadable && DarlingRetention.TargetsRawRelation(row.CollectorName);

            var line = string.Format(
                CultureInfo.InvariantCulture,
                "  {0}: enabled={1}  frequency={2}  retention={3}",
                scope, row.Enabled is bool en ? (en ? "true" : "false") : "(inherited)", frequency, retention);
            if (row.Databases is not null)
            {
                line += row.Databases.Count == 0
                    ? "  databases=[] (explicit: no scope at this level)"
                    : "  databases=[" + string.Join(", ", row.Databases) + "]";
            }

            lines.Add(line);
        }

        if (rows.Any(r => r.ServerId is not null) && rows.Any(r => r.ServerId is null))
        {
            lines.Add("  (a server's own row wins over the fleet-wide row for that server, column by column)");
        }

        /* #11043: a catalog read that failed shows no raw figure, and says so, rather than print a figure for a store it could not identify. */
        if (rawFigureUnreadable)
        {
            lines.Add("  (raw rows: " + DarlingRetention.GatedRawUnreadableNote + ")");
        }

        AppendRunTimeLines(lines, collectorName, runTimes);
        return lines;
    }

    /// <summary>The scope a read-back row is printed under: <c>fleet-wide</c>, or the server's registry label with its id, or the
    /// id alone for a server with no registry row (one that has never connected).</summary>
    private static string DescribeReadbackScope(int? serverId, string? serverLabel) =>
        serverId is null
            ? "fleet-wide"
            : string.IsNullOrEmpty(serverLabel)
                ? string.Format(CultureInfo.InvariantCulture, "server_id {0} (not in the servers registry)", serverId)
                : string.Format(CultureInfo.InvariantCulture, "{0} (server_id {1})", serverLabel, serverId);

    /// <summary>The run-time lines of the read-back (#4938): a heading and one line per row (scope, then the time on the server's clock, or "none" for a server opted out of the fleet's time).
    /// Nothing is printed for a collector with no run time.</summary>
    private static void AppendRunTimeLines(List<string> lines, string collectorName, IReadOnlyList<CollectorRunTimeReadbackRow>? runTimes)
    {
        if (runTimes is null || runTimes.Count == 0)
        {
            return;
        }

        lines.Add($"Run times in the store for {collectorName}:");
        foreach (var runTime in runTimes)
        {
            lines.Add("  " + DescribeReadbackScope(runTime.ServerId, runTime.ServerLabel)
                + ": run_at=" + DescribeRunAt(runTime.RunAtMinute, runTime.ServerId is null));
        }
    }

    private static string DescribeFrequency(int minutes) =>
        minutes == 0 ? "on load only" : string.Format(CultureInfo.InvariantCulture, "every {0} min", minutes);

    /// <summary>A stored run time as the read-back prints it (#4938): <c>HH:MM server time</c>, or for -1 the "no fixed time" reading, which on a server's own row also says it stops the fleet's time for that server.
    /// A value outside the column's range (a CHECK keeps it from being stored) prints as what it is rather than failing the read-back.</summary>
    private static string DescribeRunAt(int runAtMinute, bool fleetRow) =>
        runAtMinute == -1
            ? (fleetRow ? "none (no fixed time)" : "none (no fixed time on this server)")
            : runAtMinute is >= 0 and < 1440
                ? CollectorRunTime.Format(runAtMinute) + " server time"
                : string.Format(CultureInfo.InvariantCulture, "{0} (not a valid run time)", runAtMinute);

    /// <summary>Exit codes <see cref="ToggleCollectorAsync"/> returns for <c>--enable-collector</c> and
    /// <c>--disable-collector</c> (#4744): one code for a usage or configuration problem and another for a store that
    /// cannot be reached or refuses the change, so a script can tell them apart instead of reading every failure as a
    /// bare 1. The same idea as <see cref="CheckSettingsExitCode"/>, with the two failure kinds these verbs have.</summary>
    public static class CollectorToggleExitCode
    {
        /// <summary>The row was written and read back.</summary>
        public const int Success = 0;

        /// <summary>Bad arguments, a config that is missing or invalid, a connection string that cannot be used, a
        /// managed store's credential that is not stored or cannot be read, an unknown collector, a
        /// <c>--server</c> that names no server or more than one, or (<c>--set-collector-run-at</c> only) a store that has not
        /// been upgraded to the run-time table yet.</summary>
        public const int UsageOrConfig = 1;

        /// <summary>The store cannot be reached, or it refuses the write (or the read-back after it).</summary>
        public const int StoreUnavailable = 2;
    }

    /// <summary><c>--enable-collector</c> / <c>--disable-collector</c> (#3752): flips one collector's <c>enabled</c> flag in <c>config.config_collector_schedules</c>,
    /// fleet-wide or for one server with <c>--server</c>, and prints the rows read back.
    /// <c>long_query_completions</c> ships OFF (#1496) and the only other writer was the Viewer's window, which a headless service lacks.
    /// The verb owns no SQL: it runs the <c>enable_collector</c> plan from <see cref="DarlingCommandExecutor.ResolvePlan"/> in process (a queued command needs the running service), touching only <c>enabled</c>.
    /// <c>--server</c> resolves by the write rule <see cref="DarlingMcpServerAdminTools.ResolveForRemoval"/> (#3541), refusing an ambiguous name with the candidates named.
    /// No Windows guard (as <c>--add-server</c>): a managed store's DPAPI credential is checked where it is read.
    /// Exit codes are <see cref="CollectorToggleExitCode"/>'s (#4744): 0 written and read back, 1 argument, config, credential or server-resolution problem, 2 store unreachable or refusing.</summary>
    /// <param name="rest">The arguments AFTER the verb itself.</param>
    public static async Task<int> ToggleCollectorAsync(
        bool enable, string[] rest, TextWriter output, TextWriter error, CancellationToken cancellationToken)
    {
        var verb = enable ? "--enable-collector" : "--disable-collector";

        if (!TryParseCollectorToggleArgs(verb, rest, out var typedName, out var serverName, out var configPath, out var argError))
        {
            error.WriteLine(argError);
            output.WriteLine(CollectorToggleUsageText());
            return CollectorToggleExitCode.UsageOrConfig;
        }

        /* Validate the name BEFORE touching config or the store, through the executor itself: a fleet-scoped plan
           for the typed name either resolves (StoreWrite) or fails with the executor's own reason, and a typo
           never opens a connection. The canonical spelling is what gets written (see CanonicalCollectorName). */
        var collectorName = CanonicalCollectorName(typedName) ?? typedName!;
        var preflight = PlanCollectorToggle(enable, collectorName, serverId: null);
        if (preflight.Kind != CommandKind.StoreWrite)
        {
            error.WriteLine(preflight.FailReason ?? $"{verb}: the executor refused the request.");
            output.WriteLine(CollectorToggleUsageText());
            return CollectorToggleExitCode.UsageOrConfig;
        }

        var created = TryCreateCollectorStoreDataSource(verb, configPath, error);
        if (created is null)
        {
            return CollectorToggleExitCode.UsageOrConfig;
        }

        await using var dataSource = created;

        output.WriteLine();
        output.WriteLine($"PerformanceMonitor Darling — {(enable ? "enable" : "disable")} a collector ({verb})");
        output.WriteLine();

        var scope = await ResolveCollectorScopeAsync(dataSource, serverName, error);
        if (scope.FailureExitCode is int scopeFailure)
        {
            return scopeFailure;
        }

        var serverId = scope.ServerId;
        var scopeLabel = scope.Label;

        /* The executor's plan for the FINAL scope — the same call the pre-flight made, now with the server
           resolved — executed through the executor's own store-write path. */
        var plan = PlanCollectorToggle(enable, collectorName, serverId);
        try
        {
            await DarlingCommandExecutor.ExecuteStoreWriteAsync(dataSource, plan, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            error.WriteLine($"Could not update the control-plane store: {ex.Message}");
            return CollectorToggleExitCode.StoreUnavailable;
        }

        output.WriteLine($"  [{(enable ? "ENABLED" : "DISABLED")}] {collectorName} — {scopeLabel} ({plan.SuccessStatus}).");
        output.WriteLine();

        return await PrintCollectorScheduleReadbackAsync(dataSource, collectorName, output, error, cancellationToken);
    }

    /// <summary>The store connection the collector schedule verbs open, <see cref="ToggleCollectorAsync"/> and <see cref="SetCollectorRunAtAsync"/>: load darling.json,
    /// check the platform for a managed store's credential, build the connection string and create the data source.
    /// One body, so a refusal reads the same from either and the store-opening call sites stay the ones <c>DarlingCliUnusableStoreConnectionTests</c> counts.
    /// Returns null after writing the reason to <paramref name="error"/> (always <see cref="CollectorToggleExitCode.UsageOrConfig"/>). The caller disposes the data source.</summary>
    private static NpgsqlDataSource? TryCreateCollectorStoreDataSource(string verb, string? configPath, TextWriter error)
    {
        DarlingConfig config;
        try
        {
            config = DarlingConfig.Load(configPath);
        }
        catch (Exception ex)
        {
            error.WriteLine($"Could not load configuration: {ex.Message}");
            return null;
        }

        var postgres = config.Postgres;
        if (postgres is null)
        {
            error.WriteLine("postgres section is required.");
            return null;
        }

        /* The managed store credential is DPAPI, so it can only be read on Windows. Bring-your-own needs no such
           guard, which is why this is scoped to the managed store rather than the whole verb — the --add-server
           shape, for the --add-server reason. */
        if (postgres.Managed && !OperatingSystem.IsWindows())
        {
            error.WriteLine($"A managed Postgres store keeps its credential in DPAPI, so {verb} needs Windows. "
                + "A bring-your-own store (postgres.connectionString) works on any platform.");
            return null;
        }

        /* Building the store connection is where a string Npgsql cannot parse (sslmode=NotARealSslMode, say) and a
           managed credential file that cannot be read or unprotected both throw. That is a problem with the
           setting, not a crash: say so and exit with the usage-or-config code (#4744). The worker's own
           normalization goes with it: a bring-your-own string usually omits the collect/config search path, and the
           registry read below (--server) names the servers table bare, as every MCP read does. */
        if (!TryBuildStoreConnectionString(postgres, out var connectionString, out var unusable, ensureStoreSearchPath: true))
        {
            error.WriteLine(unusable);
            return null;
        }

        if (string.IsNullOrWhiteSpace(connectionString))
        {
            /* Written where Windows is provable in the condition itself, for the reason --add-server documents: a
               bool is not something the platform analyzer can correlate with an earlier OS guard. */
            error.WriteLine(postgres.Managed && OperatingSystem.IsWindows()
                ? DarlingStoreBootstrapEvidence.MissingStoreCredentialMessage(postgres)
                : "postgres.connectionString is empty, so there is no store to write a schedule to.");
            return null;
        }

        return PostgresTlsChainPolicy.CreateDataSource(
            DarlingStoreConnection.PinSessionTimeZoneUtc(
                DarlingStoreConnection.WithApplicationName(connectionString, DarlingManagedPostgres.CliApplicationName)));
    }

    /// <summary>What <see cref="ResolveCollectorScopeAsync"/> decided: the schedule row a verb writes, or the exit code it stops with.</summary>
    internal readonly record struct CollectorScope(int? ServerId, string Label, int? FailureExitCode, string? ServerName = null)
    {
        /// <summary>No <c>--server</c>: the fleet-wide row (<c>server_id</c> NULL).</summary>
        public static CollectorScope Fleet { get; } = new(null, "fleet-wide", null);

        /// <summary>The server could not be resolved, so nothing is written and the verb returns <paramref name="exitCode"/>.</summary>
        public static CollectorScope Failed(int exitCode) => new(null, string.Empty, exitCode);
    }

    /// <summary>The scope of a collector schedule write, shared by <see cref="ToggleCollectorAsync"/> and <see cref="SetCollectorRunAtAsync"/>: no <c>--server</c> is the fleet-wide row,
    /// a name is resolved against the enabled <c>servers</c> registry by the WRITE rule, <see cref="DarlingMcpServerAdminTools.ResolveForRemoval"/> (#3541),
    /// and a miss or ambiguous partial name is refused with the candidates named and "Nothing was changed." The one place either verb resolves a server.</summary>
    internal static async Task<CollectorScope> ResolveCollectorScopeAsync(NpgsqlDataSource dataSource, string? serverName, TextWriter error)
    {
        if (serverName is null)
        {
            return CollectorScope.Fleet;
        }

        List<RegisteredServer> servers;
        try
        {
            servers = await DarlingServerResolver.LoadEnabledAsync(dataSource, CancellationToken.None);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            error.WriteLine($"Could not read the servers registry from the store: {ex.Message}");
            return CollectorScope.Failed(CollectorToggleExitCode.StoreUnavailable);
        }

        var target = DarlingMcpServerAdminTools.ResolveForRemoval(servers, serverName, nameClash: NameClash.Refuse);
        if (target.Candidates.Count == 0)
        {
            /* The read resolver's miss message: the local listing (a typo is the commonest miss) plus the
               #2339 peer disclosure when another store declares coverage of the name. The resolver hands it
               back as the `invalid` envelope since #3739; stderr is TEXT, so the sentence is read out of it. */
            var (_, missMessage) = DarlingServerResolver.ResolveOrError(servers, serverName);
            error.WriteLine(missMessage is null ? $"Could not resolve server '{serverName}'." : McpHelpers.ErrorMessageOf(missMessage));
            error.WriteLine("Nothing was changed.");
            return CollectorScope.Failed(CollectorToggleExitCode.UsageOrConfig);
        }

        if (target.Candidates.Count > 1)
        {
            error.WriteLine(
                $"'{serverName}' matches {target.Candidates.Count} servers " +
                $"({(target.MatchedBy == "exact" ? "the same name on more than one registration" : "as a partial name")}); nothing was changed. " +
                "Re-run with ONE candidate's full storage name:");
            foreach (var candidate in target.Candidates)
            {
                error.WriteLine(string.IsNullOrEmpty(candidate.DisplayName) || candidate.DisplayName == candidate.ServerName
                    ? $"  {candidate.ServerName}"
                    : $"  {candidate.DisplayName} ({candidate.ServerName})");
            }

            return CollectorScope.Failed(CollectorToggleExitCode.UsageOrConfig);
        }

        var resolved = target.Candidates[0];
        var scopeLabel = string.IsNullOrEmpty(resolved.DisplayName) || resolved.DisplayName == resolved.ServerName
            ? resolved.ServerName
            : $"{resolved.DisplayName} ({resolved.ServerName})";
        return new CollectorScope(resolved.ServerId, scopeLabel, null, resolved.ServerName);
    }

    /// <summary>The read-back both collector schedule verbs end with: every override row printed, then the line that says no restart is needed.
    /// Returns <see cref="CollectorToggleExitCode.Success"/>, or <see cref="CollectorToggleExitCode.StoreUnavailable"/> when the rows cannot be read back (the write is already committed).</summary>
    private static async Task<int> PrintCollectorScheduleReadbackAsync(
        NpgsqlDataSource dataSource, string collectorName, TextWriter output, TextWriter error, CancellationToken cancellationToken)
    {
        /* Read back rather than echo: the rows are what the service will resolve, and printing the input would
           say nothing about a frequency override the write preserved or a per-server row the fleet row does not
           govern. A failure HERE is reported as what it is — the write is already committed. */
        List<CollectorScheduleReadbackRow> rows;
        List<CollectorRunTimeReadbackRow> runTimes;
        try
        {
            rows = await ReadCollectorScheduleRowsAsync(dataSource, collectorName, cancellationToken);
            runTimes = await ReadCollectorRunTimeRowsAsync(dataSource, collectorName, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            error.WriteLine($"The schedule write succeeded, but reading the rows back failed: {ex.Message}");
            return CollectorToggleExitCode.StoreUnavailable;
        }

        /* #11043: the store is asked which raw relations the gated raw purge owns only for a collector that writes one. */
        IReadOnlySet<string>? gatedRawRelations = null;
        var gatedRawUnreadable = false;
        if (DarlingRetention.TargetsRawRelation(collectorName))
        {
            (gatedRawRelations, gatedRawUnreadable) = await DarlingRetention.ReadGatedRawForDisplayAsync(dataSource, cancellationToken);
        }

        foreach (var line in FormatCollectorScheduleRows(collectorName, rows, runTimes, gatedRawRelations, gatedRawUnreadable))
        {
            output.WriteLine(line);
        }

        output.WriteLine();
        /* The schedule write bumps config_version through trg_bump_collector_schedules, which the worker polls
           every sweep — so say the restart is unnecessary rather than leaving them to wonder (the --add-server line). */
        output.WriteLine("The running service re-resolves its schedules on its next config poll; no restart is needed.");
        return CollectorToggleExitCode.Success;
    }

    /* ───────────────────── --set-collector-run-at (#4938) ───────────────────── */

    /// <summary>What <c>--set-collector-run-at</c> prints when its arguments do not parse, name no known collector or carry a time that is not <c>HH:MM</c>, <c>none</c> or <c>default</c>:
    /// to STDOUT as <see cref="CollectorToggleUsageText"/> does, with the one-line refusal on STDERR.
    /// It lists the collectors that run once a day or less often by default, because those are the ones the verb accepts
    /// (a frequency override can make another one daily, and the verb judges that against the store).</summary>
    public static string CollectorRunAtUsageText() =>
        "Usage:" + Environment.NewLine +
        "  " + OperatorVerbForm.EntryPointHere() + " --set-collector-run-at <collector> <HH:MM|none|default> [--server <server>] [--config <path to darling.json>]" + Environment.NewLine +
        Environment.NewLine +
        "<collector> is a collector name as collection health reports it, one that runs once a day or less often." + Environment.NewLine +
        "HH:MM is a 24-hour time of day, 00:00 to 23:59, on the monitored server's own clock (server time): the collector starts in" + Environment.NewLine +
        "that hour instead of whenever the service happened to start. Each server starts at its own minute inside the hour, so a" + Environment.NewLine +
        "fleet-wide time does not start every server at once." + Environment.NewLine +
        "none stops a fixed time: on a server's own row it keeps the fleet's time from applying to that server, and on the fleet-wide" + Environment.NewLine +
        "row it clears the time." + Environment.NewLine +
        "default clears the row's time, so the next level applies again (a server's row falls back to the fleet-wide time)." + Environment.NewLine +
        "Without --server the change is FLEET-WIDE (the schedule row with no server); --server <server> writes that server's own row" + Environment.NewLine +
        "instead (its display name or storage name, as the Viewer and the MCP tools show it)." + Environment.NewLine +
        "Only the run time is written; the enabled flag, frequency and retention already on the row are kept. A time on a collector that" + Environment.NewLine +
        "runs more often than once a day is refused: change its frequency, or clear the time." + Environment.NewLine +
        Environment.NewLine +
        "Collectors that run once a day or less often by default (\"ships OFF\" = opt-in):" + Environment.NewLine +
        KnownCollectorsText((name, _) => CollectorRunTime.AllowsRunAt(CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes(
            CollectorScheduleDefaults.ResolveFrequencyMinutes(name, null, null, runAtSet: true))));

    /// <summary>Parses <c>--set-collector-run-at</c>'s trailing arguments strictly (as <see cref="TryParseCollectorToggleArgs"/>): two bare arguments, the collector name and the time
    /// (the plan checks it, not this grammar), plus <c>--server &lt;name&gt;</c> and <c>--config &lt;path&gt;</c> in any order. Other '-' arguments are refused. Pure.</summary>
    /// <param name="verb">The verb as typed (for the messages).</param>
    /// <param name="rest">The arguments AFTER the verb itself.</param>
    public static bool TryParseCollectorRunAtArgs(
        string verb, string[] rest, out string? collectorName, out string? runAt, out string? serverName, out string? configPath, out string? errorMessage)
    {
        collectorName = null;
        runAt = null;
        serverName = null;
        configPath = null;
        errorMessage = null;

        for (var i = 0; i < rest.Length; i++)
        {
            var arg = rest[i];
            if (string.Equals(arg, "--server", StringComparison.OrdinalIgnoreCase))
            {
                if (i + 1 >= rest.Length || rest[i + 1].StartsWith('-'))
                {
                    errorMessage = $"--server needs a server name: {verb} <collector> <HH:MM|none|default> --server <display name or storage name>";
                    return false;
                }

                serverName = rest[++i];
                continue;
            }

            if (string.Equals(arg, "--config", StringComparison.OrdinalIgnoreCase))
            {
                if (i + 1 >= rest.Length || rest[i + 1].StartsWith('-'))
                {
                    errorMessage = $"--config needs a path: {verb} <collector> <HH:MM|none|default> --config <path to darling.json>";
                    return false;
                }

                configPath = rest[++i];
                continue;
            }

            if (arg.StartsWith('-'))
            {
                errorMessage = $"Unknown option for {verb}: {arg}";
                return false;
            }

            if (collectorName is null)
            {
                collectorName = arg;
                continue;
            }

            if (runAt is null)
            {
                runAt = arg;
                continue;
            }

            errorMessage = $"{verb} takes ONE collector name and ONE time; got '{collectorName}', '{runAt}' and '{arg}'.";
            return false;
        }

        if (string.IsNullOrWhiteSpace(collectorName))
        {
            errorMessage = $"{verb} needs a collector name and a time.";
            return false;
        }

        if (runAt is null)
        {
            errorMessage = $"{verb} needs a time: HH:MM, none or default.";
            return false;
        }

        return true;
    }

    /// <summary>The store command this verb stands in for: the <c>set_collector_run_at</c> row the command plane carries for the same request, minus the queue
    /// (<see cref="BuildCollectorToggleCommand"/>'s shape). <paramref name="runAt"/> is the text as typed, which the plan reads.</summary>
    internal static ClaimedCommand BuildCollectorRunAtCommand(string collectorName, string runAt, int? serverId) =>
        new(
            CommandId: 0,
            CommandType: "set_collector_run_at",
            TargetServerId: serverId,
            ArgsJson: JsonSerializer.Serialize(new { collector_name = collectorName, run_at = runAt }),
            RequestedBy: "cli");

    /// <summary>The plan the verb executes: <see cref="DarlingCommandExecutor.ResolvePlan"/> over <see cref="BuildCollectorRunAtCommand"/>, nothing else,
    /// so the refusals ("unknown collector", a time that is not <c>HH:MM</c>) are the executor's. A test holds this equal to the executor's plan. Pure.</summary>
    internal static CommandPlan PlanCollectorRunAt(string collectorName, string runAt, int? serverId) =>
        DarlingCommandExecutor.ResolvePlan(BuildCollectorRunAtCommand(collectorName, runAt, serverId));

    /// <summary>The interval, in minutes, a run time is judged against for the row the verb writes: the target row's frequency, else (for a server) the fleet row's, else the code default,
    /// by <see cref="CollectorScheduleDefaults.ResolveFrequencyMinutes"/> (the rule the service schedules by), then <see cref="CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes"/>
    /// so an on-load collector counts as daily. Pure over the rows <see cref="ReadCollectorScheduleRowsAsync"/> read.</summary>
    internal static int ResolveRunAtInterval(string collectorName, int? serverId, IReadOnlyList<CollectorScheduleReadbackRow> rows)
    {
        var fleet = rows.FirstOrDefault(r => r.ServerId is null);
        var server = serverId is int id ? rows.FirstOrDefault(r => r.ServerId == id) : null;
        /* #11009: the interval is judged for a run time being written, so a server_config row with no frequency counts as daily. */
        var frequency = CollectorScheduleDefaults.ResolveFrequencyMinutes(collectorName, server?.FrequencyMinutes, fleet?.FrequencyMinutes, runAtSet: true);
        return CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes(frequency);
    }

    /// <summary>The refusal for a time of day on a collector whose interval for the row being written is not a whole number of days
    /// (<see cref="CollectorRunTime.AllowsRunAt"/> over <see cref="ResolveRunAtInterval"/>), or null when it is fine.
    /// One rule for <c>--set-collector-run-at</c> and the MCP <c>set_collector_run_at</c> tool (#6227). Pure over the rows already read.</summary>
    internal static string? RunAtIntervalRefusal(string collectorName, int? serverId, IReadOnlyList<CollectorScheduleReadbackRow> rows)
    {
        var interval = ResolveRunAtInterval(collectorName, serverId, rows);
        return CollectorRunTime.AllowsRunAt(interval) ? null : CollectorRunTime.IntervalRefusalMessage(collectorName, interval);
    }

    /// <summary><c>--set-collector-run-at</c> (#4938): sets, stops or clears the time of day a once-a-day collector runs in <c>config.config_collector_run_times</c>,
    /// fleet-wide or for one server with <c>--server</c>, and prints the rows read back. Same shape as the toggle verbs, and the verb owns no SQL.
    /// A time is accepted only when the interval for the row being written is whole days (<see cref="CollectorRunTime.AllowsRunAt"/>, <see cref="ResolveRunAtInterval"/>),
    /// else <see cref="CollectorRunTime.IntervalRefusalMessage"/> and nothing is written. <c>none</c> and <c>default</c> are never refused.
    /// Exit codes are <see cref="CollectorToggleExitCode"/>'s: 1 also covers a store lacking the run-time table (<see cref="RunTimeTableMissingMessage"/>), 2 a store that cannot be reached or refuses the change.</summary>
    /// <param name="rest">The arguments AFTER the verb itself.</param>
    public static async Task<int> SetCollectorRunAtAsync(
        string[] rest, TextWriter output, TextWriter error, CancellationToken cancellationToken)
    {
        const string Verb = "--set-collector-run-at";

        if (!TryParseCollectorRunAtArgs(Verb, rest, out var typedName, out var runAtText, out var serverName, out var configPath, out var argError))
        {
            error.WriteLine(argError);
            output.WriteLine(CollectorRunAtUsageText());
            return CollectorToggleExitCode.UsageOrConfig;
        }

        /* Validate the name and the time BEFORE touching config or the store, through the executor itself: a fleet-scoped plan either
           resolves (StoreWrite) or fails with the executor's own reason, so a typo or a bad time never opens a connection. The
           canonical spelling of the name is what gets written (see CanonicalCollectorName). */
        var collectorName = CanonicalCollectorName(typedName) ?? typedName!;
        var preflight = PlanCollectorRunAt(collectorName, runAtText!, serverId: null);
        if (preflight.Kind != CommandKind.StoreWrite)
        {
            error.WriteLine(preflight.FailReason ?? $"{Verb}: the executor refused the request.");
            output.WriteLine(CollectorRunAtUsageText());
            return CollectorToggleExitCode.UsageOrConfig;
        }

        var created = TryCreateCollectorStoreDataSource(Verb, configPath, error);
        if (created is null)
        {
            return CollectorToggleExitCode.UsageOrConfig;
        }

        await using var dataSource = created;

        output.WriteLine();
        output.WriteLine($"PerformanceMonitor Darling — set a collector's run time ({Verb})");
        output.WriteLine();

        var scope = await ResolveCollectorScopeAsync(dataSource, serverName, error);
        if (scope.FailureExitCode is int scopeFailure)
        {
            return scopeFailure;
        }

        /* The interval check, for a time only. It reads the rows through the toggle verbs' own read-back, before anything is written. */
        var isTime = CollectorRunTime.TryParse(runAtText, out var minuteOfDay);
        if (isTime)
        {
            List<CollectorScheduleReadbackRow> existing;
            try
            {
                existing = await ReadCollectorScheduleRowsAsync(dataSource, collectorName, cancellationToken);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                error.WriteLine($"Could not read the schedule rows from the store: {ex.Message}");
                return CollectorToggleExitCode.StoreUnavailable;
            }

            if (RunAtIntervalRefusal(collectorName, scope.ServerId, existing) is string intervalRefusal)
            {
                error.WriteLine(intervalRefusal);
                error.WriteLine("Nothing was changed.");
                return CollectorToggleExitCode.UsageOrConfig;
            }
        }

        /* The executor's plan for the FINAL scope, executed through the executor's own store-write path. */
        var plan = PlanCollectorRunAt(collectorName, runAtText!, scope.ServerId);
        try
        {
            await DarlingCommandExecutor.ExecuteStoreWriteAsync(dataSource, plan, cancellationToken);
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.UndefinedTable)
        {
            /* The plan names the run-time table and no other table a store can lack, so an undefined table here is a store
               the service has not migrated to it yet (V160), and the one statement wrote nothing. The toggle verbs read such a
               store back without it; this verb cannot write without it, so it says why in plain words and exits with the code
               of its other refusals of a store that is not ready. The state code, not the message text, is what is matched:
               lc_messages is not always English. */
            error.WriteLine(RunTimeTableMissingMessage(Verb));
            error.WriteLine("Nothing was changed.");
            return CollectorToggleExitCode.UsageOrConfig;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            error.WriteLine($"Could not update the control-plane store: {ex.Message}");
            return CollectorToggleExitCode.StoreUnavailable;
        }

        var cleared = plan.SuccessStatus.Contains("cleared", StringComparison.Ordinal);
        var detail = cleared
            ? "run time cleared"
            : isTime
                ? $"run at {CollectorRunTime.Format(minuteOfDay)} server time"
                : "no fixed run time on this server";
        output.WriteLine($"  [{(cleared ? "CLEARED" : "SET")}] {collectorName} — {scope.Label} ({detail}).");
        output.WriteLine();

        return await PrintCollectorScheduleReadbackAsync(dataSource, collectorName, output, error, cancellationToken);
    }

    /* ───────────────────── --set-collector-frequency / --set-collector-retention (#6227) ───────────────────── */

    private static string ColumnVerb(CollectorScheduleColumn column) =>
        column == CollectorScheduleColumn.FrequencyMinutes ? "--set-collector-frequency" : "--set-collector-retention";

    private static string ColumnValueLabel(CollectorScheduleColumn column) =>
        column == CollectorScheduleColumn.FrequencyMinutes ? "<minutes|default>" : "<days|default>";

    /// <summary>
    /// What <c>--set-collector-frequency</c> / <c>--set-collector-retention</c> print when their arguments do not parse or the executor
    /// refuses them: to STDOUT, as <see cref="CollectorRunAtUsageText"/> does, with the one-line refusal itself on STDERR.
    /// </summary>
    public static string CollectorColumnUsageText(CollectorScheduleColumn column)
    {
        var frequency = column == CollectorScheduleColumn.FrequencyMinutes;
        return "Usage:" + Environment.NewLine +
            $"  {OperatorVerbForm.EntryPointHere()} {ColumnVerb(column)} <collector> {ColumnValueLabel(column)} [--server <server>] [--config <path to darling.json>]" + Environment.NewLine +
            Environment.NewLine +
            "<collector> is a collector name as collection health reports it." + Environment.NewLine +
            (frequency
                ? $"<minutes> is how often the collector runs: a whole number from 0 to {CollectorScheduleDefaults.MaxFrequencyMinutes} (one year), where 0 means once when the server loads."
                : $"<days> is how many days the collector's data is kept: a whole number from 1 to {CollectorScheduleDefaults.MaxRetentionDays} (ten years).") + Environment.NewLine +
            "default clears the row's value, so the next level applies again (a server's row falls back to the fleet-wide value, the fleet-wide row to the code default)." + Environment.NewLine +
            (frequency
                ? "Without --server the change is FLEET-WIDE (the schedule row with no server); --server <server> writes that server's own row" + Environment.NewLine +
                  "instead (its display name or storage name, as the Viewer and the MCP tools show it)." + Environment.NewLine
                : "Retention is FLEET-WIDE: the purge reads one value per collector for every server. --server <server> is accepted only with default," + Environment.NewLine +
                  "to remove a retention an older build stored for that server (its display name or storage name); a number with --server is refused." + Environment.NewLine) +
            "Only this one value is written: the other columns on the row are kept, and a row the verb creates stores no enabled flag of its" + Environment.NewLine +
            "own, so it follows the fleet-wide row and the code default." + Environment.NewLine +
            Environment.NewLine +
            "Collectors:" + Environment.NewLine +
            KnownCollectorsText((_, _) => true);
    }

    /// <summary>The refusal for a retention value set for ONE server. The purge reads only the fleet-wide retention (a per-server value
    /// cannot apply to a table every server shares), so a per-server value would be stored and never used. Clearing one stays allowed,
    /// so a value an older build stored can still be removed.</summary>
    internal const string PerServerRetentionRefusalText =
        "Collector retention is fleet-wide: one value per collector applies to every server, so a retention set for one server would change nothing. "
        + "Set it without a server to change the fleet-wide retention (frequency and enabled can still be set per server). Nothing was changed.";

    /// <summary>The refusal when retention is set (not cleared) with a server named, else null. Shared by the CLI verb and the MCP tool. Pure.</summary>
    internal static string? PerServerRetentionRefusal(bool isRetention, bool clears, string? serverName) =>
        isRetention && !clears && !string.IsNullOrWhiteSpace(serverName) ? PerServerRetentionRefusalText : null;

    /// <summary>Parses <c>--set-collector-frequency</c> and <c>--set-collector-retention</c>'s trailing arguments STRICTLY, as <see cref="TryParseCollectorRunAtArgs"/> does:
    /// two bare arguments, the collector name and the value (a number or <c>default</c>, which the plan checks), plus <c>--server &lt;name&gt;</c> and <c>--config &lt;path&gt;</c> in any order. Pure.</summary>
    public static bool TryParseCollectorColumnArgs(
        string verb, CollectorScheduleColumn column, string[] rest, out string? collectorName, out string? value, out string? serverName, out string? configPath, out string? errorMessage)
    {
        collectorName = null;
        value = null;
        serverName = null;
        configPath = null;
        errorMessage = null;
        var label = ColumnValueLabel(column);

        for (var i = 0; i < rest.Length; i++)
        {
            var arg = rest[i];
            if (string.Equals(arg, "--server", StringComparison.OrdinalIgnoreCase))
            {
                if (i + 1 >= rest.Length || rest[i + 1].StartsWith('-'))
                {
                    errorMessage = $"--server needs a server name: {verb} <collector> {label} --server <display name or storage name>";
                    return false;
                }

                serverName = rest[++i];
                continue;
            }

            if (string.Equals(arg, "--config", StringComparison.OrdinalIgnoreCase))
            {
                if (i + 1 >= rest.Length || rest[i + 1].StartsWith('-'))
                {
                    errorMessage = $"--config needs a path: {verb} <collector> {label} --config <path to darling.json>";
                    return false;
                }

                configPath = rest[++i];
                continue;
            }

            /* A negative number starts with '-' but is a value, not an option: the executor's bounds refuse it in their own words. */
            if (arg.StartsWith('-') && !int.TryParse(arg, NumberStyles.Integer, CultureInfo.InvariantCulture, out _))
            {
                errorMessage = $"Unknown option for {verb}: {arg}";
                return false;
            }

            if (collectorName is null)
            {
                collectorName = arg;
                continue;
            }

            if (value is null)
            {
                value = arg;
                continue;
            }

            errorMessage = $"{verb} takes ONE collector name and ONE value; got '{collectorName}', '{value}' and '{arg}'.";
            return false;
        }

        if (string.IsNullOrWhiteSpace(collectorName))
        {
            errorMessage = $"{verb} needs a collector name and a value.";
            return false;
        }

        if (value is null)
        {
            errorMessage = $"{verb} needs a value: {(column == CollectorScheduleColumn.FrequencyMinutes ? "a number of minutes" : "a number of days")} or default.";
            return false;
        }

        return true;
    }

    /// <summary>The store command these verbs stand in for: the <c>set_collector_frequency</c> / <c>set_collector_retention</c> row the command plane carries, minus the queue.
    /// A whole-number value goes as a JSON number and anything else as the text typed (<c>default</c> clears), which the plan checks.</summary>
    internal static ClaimedCommand BuildCollectorColumnCommand(CollectorScheduleColumn column, string collectorName, string value, int? serverId)
    {
        var frequency = column == CollectorScheduleColumn.FrequencyMinutes;
        var args = new Dictionary<string, object?> { ["collector_name"] = collectorName };
        args[frequency ? "frequency_minutes" : "retention_days"] =
            int.TryParse(value, NumberStyles.Integer, CultureInfo.InvariantCulture, out var number) ? number : value;
        return new ClaimedCommand(
            CommandId: 0,
            CommandType: frequency ? "set_collector_frequency" : "set_collector_retention",
            TargetServerId: serverId,
            ArgsJson: JsonSerializer.Serialize(args),
            RequestedBy: "cli");
    }

    /// <summary>The plan the verbs execute: <see cref="DarlingCommandExecutor.ResolvePlan"/> over <see cref="BuildCollectorColumnCommand"/>,
    /// nothing else, so the verbs own no SQL and the refusals (unknown collector, a value out of bounds) are the executor's. Pure.</summary>
    internal static CommandPlan PlanCollectorColumn(CollectorScheduleColumn column, string collectorName, string value, int? serverId) =>
        DarlingCommandExecutor.ResolvePlan(BuildCollectorColumnCommand(column, collectorName, value, serverId));

    /// <summary><c>--set-collector-frequency</c> and <c>--set-collector-retention</c> (#6227): set or clear one column of the collector's <c>config.config_collector_schedules</c> row,
    /// shaped like <see cref="SetCollectorRunAtAsync"/>. Exit codes are <see cref="CollectorToggleExitCode"/>'s.</summary>
    /// <param name="column">Which value the verb sets.</param>
    /// <param name="rest">The arguments AFTER the verb itself.</param>
    public static async Task<int> SetCollectorColumnAsync(
        CollectorScheduleColumn column, string[] rest, TextWriter output, TextWriter error, CancellationToken cancellationToken)
    {
        var verb = ColumnVerb(column);
        var frequency = column == CollectorScheduleColumn.FrequencyMinutes;

        if (!TryParseCollectorColumnArgs(verb, column, rest, out var typedName, out var valueText, out var serverName, out var configPath, out var argError))
        {
            error.WriteLine(argError);
            output.WriteLine(CollectorColumnUsageText(column));
            return CollectorToggleExitCode.UsageOrConfig;
        }

        var valueWord = valueText!.Trim();
        var clearsValue = valueWord.Equals("default", StringComparison.OrdinalIgnoreCase) || valueWord.Equals("none", StringComparison.OrdinalIgnoreCase);
        if (PerServerRetentionRefusal(column == CollectorScheduleColumn.RetentionDays, clearsValue, serverName) is { } perServerRefusal)
        {
            error.WriteLine(perServerRefusal);
            return CollectorToggleExitCode.UsageOrConfig;
        }

        /* #12001: the executor words a value that is not a number for its args_json, which the command line does not have, so the verb
           words it for the command line first. */
        if (!clearsValue && !int.TryParse(valueWord, NumberStyles.Integer, CultureInfo.InvariantCulture, out _))
        {
            error.WriteLine($"{verb} needs a whole number of {(frequency ? "minutes" : "days")}, or default to clear it: '{valueWord}' is not one.");
            output.WriteLine(CollectorColumnUsageText(column));
            return CollectorToggleExitCode.UsageOrConfig;
        }

        var collectorName = CanonicalCollectorName(typedName) ?? typedName!;
        var preflight = PlanCollectorColumn(column, collectorName, valueText!, serverId: null);
        if (preflight.Kind != CommandKind.StoreWrite)
        {
            error.WriteLine(preflight.FailReason ?? $"{verb}: the executor refused the request.");
            output.WriteLine(CollectorColumnUsageText(column));
            return CollectorToggleExitCode.UsageOrConfig;
        }

        var created = TryCreateCollectorStoreDataSource(verb, configPath, error);
        if (created is null)
        {
            return CollectorToggleExitCode.UsageOrConfig;
        }

        await using var dataSource = created;

        output.WriteLine();
        output.WriteLine($"PerformanceMonitor Darling — set a collector's {(frequency ? "frequency" : "retention")} ({verb})");
        output.WriteLine();

        var scope = await ResolveCollectorScopeAsync(dataSource, serverName, error);
        if (scope.FailureExitCode is int scopeFailure)
        {
            return scopeFailure;
        }

        var plan = PlanCollectorColumn(column, collectorName, valueText!, scope.ServerId);
        try
        {
            await DarlingCommandExecutor.ExecuteStoreWriteAsync(dataSource, plan, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            error.WriteLine($"Could not update the control-plane store: {ex.Message}");
            return CollectorToggleExitCode.StoreUnavailable;
        }

        var cleared = plan.SuccessStatus.Contains("cleared", StringComparison.Ordinal);
        output.WriteLine(cleared
            ? $"  [CLEARED] {collectorName} — {scope.Label} ({(frequency ? "frequency" : "retention")} cleared)."
            : $"  [SET] {collectorName} — {scope.Label} ({(frequency ? "frequency" : "retention")} {valueText}{(frequency ? " minutes" : " days")}).");
        output.WriteLine();

        return await PrintCollectorScheduleReadbackAsync(dataSource, collectorName, output, error, cancellationToken);
    }

    /// <summary>What <c>--set-collector-run-at</c> says on a store that has no run-time table yet (<paramref name="verb"/> is the
    /// verb as typed). Plain words, no store error text. Pure, so the sentence pins.</summary>
    internal static string RunTimeTableMissingMessage(string verb) =>
        $"The store has not been upgraded to the run-time table yet. Start the service once to migrate it, then run {verb} again.";

    /// <summary>Exit codes <see cref="DropXeSessionsAsync(string[], TextWriter, TextWriter, CancellationToken)"/> returns for
    /// <c>--drop-xe-sessions</c> (#4732), in the two-failure-kind shape <see cref="CollectorToggleExitCode"/> uses, so a script
    /// can tell its own mistake from a server that is down.</summary>
    public static class DropXeSessionsExitCode
    {
        /// <summary>Every session found was dropped (listed, with <c>--dry-run</c>), none was there, or <c>--print-sql</c> printed. An
        /// excluded database that could not be searched for the long-query session is a note on stderr and does not change it.</summary>
        public const int Success = 0;

        /// <summary>Bad arguments, a configuration that is missing or invalid, a store setting that cannot be used, or a server name
        /// that matches no server (the message names <c>--print-sql</c>) or more than one.</summary>
        public const int UsageOrConfig = 1;

        /// <summary>The server cannot be connected to, cannot be searched (all of it, or one monitored database of it), or refused a DROP.</summary>
        public const int TargetUnavailable = 2;
    }

    /// <summary>The grammar <c>--drop-xe-sessions</c> prints when its arguments are wrong. Pure ASCII.</summary>
    public static string DropXeSessionsUsageText() =>
        "Usage:" + Environment.NewLine +
        "  --drop-xe-sessions <server-name> [--dry-run] [--config <path>]" + Environment.NewLine +
        "      Connect to the named server (resolved from the configuration exactly as --validate-config resolves it) and drop the" + Environment.NewLine +
        $"      Darling Extended Events sessions on it: {DarlingXeSessionCleanup.SessionNamesPhrase()}, and this install's own, server scope, and on" + Environment.NewLine +
        "      Azure SQL Database the database-scoped copies in each monitored database, and for the long query completions session in the" + Environment.NewLine +
        "      databases the server excludes too (not in a database another registration of the server keeps it in, by that registration's long query setting). --dry-run lists them and drops nothing." + Environment.NewLine +
        "      Elsewhere it leaves this install's long query session in place, with a note, when another registration of this install on the same instance keeps it." + Environment.NewLine +
        "      It lists the sessions of other installs with a guarded DROP statement and never drops them." + Environment.NewLine +
        "      An excluded database that cannot be opened is reported as a note and does not change the exit code (a session left in it needs a manual drop); a monitored database that cannot be opened exits 2." + Environment.NewLine +
        "      Removing a server drops only this install's own sessions. Run it just before you remove the server to drop the shared ones too (it finds only a server this service still monitors, and stops that server's deadlock and blocked-process capture until this service reconnects); after the removal, use --print-sql." + Environment.NewLine +
        "  --drop-xe-sessions --print-sql" + Environment.NewLine +
        "      Print guarded DROP statements for the shared sessions, and a query that lists every install's sessions with their DROP statements, in both scopes, and connect to nothing, for a server that is no longer configured." + Environment.NewLine +
        "Credentials come only from the configuration, never from arguments.";

    /// <summary>Parses <c>--drop-xe-sessions</c>'s arguments strictly (#1581): one bare server name, <c>--dry-run</c>, <c>--print-sql</c> and <c>--config &lt;path&gt;</c>. Other '-' arguments are refused.
    /// <c>--print-sql</c> connects to nothing, so it refuses a server name, <c>--dry-run</c> or <c>--config</c> rather than ignoring them. Pure.</summary>
    /// <param name="rest">The arguments AFTER the verb itself.</param>
    public static bool TryParseDropXeSessionsArgs(
        string[] rest, out string? serverName, out bool dryRun, out bool printSql, out string? configPath, out string? errorMessage)
    {
        const string verb = "--drop-xe-sessions";
        serverName = null;
        dryRun = false;
        printSql = false;
        configPath = null;
        errorMessage = null;

        for (var i = 0; i < rest.Length; i++)
        {
            var arg = rest[i];
            if (string.Equals(arg, "--dry-run", StringComparison.OrdinalIgnoreCase))
            {
                dryRun = true;
                continue;
            }

            if (string.Equals(arg, "--print-sql", StringComparison.OrdinalIgnoreCase))
            {
                printSql = true;
                continue;
            }

            if (string.Equals(arg, "--config", StringComparison.OrdinalIgnoreCase))
            {
                if (i + 1 >= rest.Length || rest[i + 1].StartsWith('-'))
                {
                    errorMessage = $"--config needs a path: {verb} <server-name> --config <path to darling.json>";
                    return false;
                }

                configPath = rest[++i];
                continue;
            }

            if (arg.StartsWith('-'))
            {
                errorMessage = $"Unknown option for {verb}: {arg}";
                return false;
            }

            if (serverName is not null)
            {
                errorMessage = $"{verb} takes ONE server name; got '{serverName}' and '{arg}'.";
                return false;
            }

            serverName = arg;
        }

        if (printSql)
        {
            if (serverName is not null)
            {
                errorMessage = $"{verb} --print-sql takes no server name: it prints the same statements for any server and connects to nothing.";
                return false;
            }

            if (dryRun)
            {
                errorMessage = $"{verb} --print-sql takes no --dry-run: it connects to nothing and runs nothing.";
                return false;
            }

            if (configPath is not null)
            {
                errorMessage = $"{verb} --print-sql reads no configuration, so it takes no --config.";
                return false;
            }

            return true;
        }

        if (string.IsNullOrWhiteSpace(serverName))
        {
            errorMessage = $"{verb} needs a server name, or --print-sql for a server that is no longer configured.";
            return false;
        }

        return true;
    }

    /// <summary>The servers a typed <c>--drop-xe-sessions</c> name picks, by the WRITE rule the toggle verbs use: a storage name equal to one server's exactly (case-sensitive) picks it,
    /// otherwise every server whose display or storage name equals the text ignoring case. No partial match, because a drop on the wrong sibling is not something to guess at.
    /// Pure. Zero results is an unknown name, more than one is ambiguous.</summary>
    internal static IReadOnlyList<MonitoredServer> MatchDropXeSessionsTarget(IReadOnlyList<MonitoredServer> servers, string typed)
    {
        var byStorageName = servers.Where(s => string.Equals(s.StorageName, typed, StringComparison.Ordinal)).ToList();
        if (byStorageName.Count == 1)
        {
            return byStorageName;
        }

        return servers
            .Where(s => string.Equals(s.DisplayName, typed, StringComparison.OrdinalIgnoreCase)
                || string.Equals(s.StorageName, typed, StringComparison.OrdinalIgnoreCase))
            .ToList();
    }

    /// <summary><c>--drop-xe-sessions</c> (#4732): drops the Extended Events sessions Darling created on a server this service still monitors (run it before removing the server),
    /// or with <c>--print-sql</c> prints the guarded statements.
    /// A verb because the service does not drop them on server removal: the names are shared with Lite and other Darling services, and an unreachable server cannot be cleaned.
    /// The server is resolved as <see cref="ValidateConfigAsync"/> does (<see cref="ResolveValidationTargetsAsync"/>) and reached through <see cref="DarlingServerConnector.ConnectAsync"/>.
    /// A PostgreSQL target has no Extended Events and succeeds. An unknown name exits 1 and names <c>--print-sql</c>.
    /// Exit codes are <see cref="DropXeSessionsExitCode"/>'s: 0 all dropped, listed or absent, 1 argument, configuration or name problem, 2 server unreachable or a drop refused.
    /// No Windows guard (as <c>--enable-collector</c>): the paths that read DPAPI credentials say so.</summary>
    /// <param name="rest">The arguments AFTER the verb itself.</param>
    public static Task<int> DropXeSessionsAsync(
        string[] rest, TextWriter output, TextWriter error, CancellationToken cancellationToken) =>
        DropXeSessionsCoreAsync(rest, ConnectXeSessionCleanupTargetAsync, output, error, cancellationToken);

    /// <summary>The connector the public verb uses: the shared server connector, wrapped as the cleanup target, with the servers
    /// the verb resolved the target in so the target knows the other registrations of an Azure SQL Database server. Throws when
    /// the server cannot be reached.</summary>
    private static async Task<IXeSessionCleanupTarget> ConnectXeSessionCleanupTargetAsync(
        MonitoredServer server, IReadOnlyList<MonitoredServer> registry, XeCleanupStoreFacts facts, IPasswordKeyRing? ring, CancellationToken cancellationToken)
    {
        var runtime = await DarlingServerConnector.ConnectAsync(server, logger: null, cancellationToken, ring);
        return new SqlServerXeSessionCleanupTarget(runtime, sessionNames: null, registry, facts);
    }

    /// <summary>The verb with the connection injected, so a test drives the connect-and-drop path without a SQL Server.</summary>
    internal static Task<int> DropXeSessionsAsync(
        string[] rest,
        Func<MonitoredServer, IReadOnlyList<MonitoredServer>, XeCleanupStoreFacts, CancellationToken, Task<IXeSessionCleanupTarget>> connect,
        TextWriter output,
        TextWriter error,
        CancellationToken cancellationToken,
        Func<DarlingConfig, CancellationToken, Task<XeCleanupStoreFacts>>? readStoreFacts = null) =>
        DropXeSessionsCoreAsync(rest, (server, registry, facts, _, token) => connect(server, registry, facts, token), output, error, cancellationToken, readStoreFacts);

    /// <summary>The verb's body. <paramref name="connect"/> is given the ring the saved password opens with, read from the key file here
    /// because nothing sets the process-wide key in a command line process (#12008). Null when the server holds no sealed password.</summary>
    internal static async Task<int> DropXeSessionsCoreAsync(
        string[] rest,
        Func<MonitoredServer, IReadOnlyList<MonitoredServer>, XeCleanupStoreFacts, IPasswordKeyRing?, CancellationToken, Task<IXeSessionCleanupTarget>> connect,
        TextWriter output,
        TextWriter error,
        CancellationToken cancellationToken,
        Func<DarlingConfig, CancellationToken, Task<XeCleanupStoreFacts>>? readStoreFacts = null)
    {
        if (!TryParseDropXeSessionsArgs(rest, out var serverName, out var dryRun, out var printSql, out var configPath, out var argError))
        {
            error.WriteLine(argError);
            output.WriteLine(DropXeSessionsUsageText());
            return DropXeSessionsExitCode.UsageOrConfig;
        }

        if (printSql)
        {
            output.WriteLine(DarlingXeSessionCleanup.GuardedDropScript());
            return DropXeSessionsExitCode.Success;
        }

        DarlingConfig config;
        try
        {
            config = DarlingConfig.Load(configPath);
        }
        catch (Exception ex)
        {
            error.WriteLine($"Could not load configuration: {ex.Message}");
            return DropXeSessionsExitCode.UsageOrConfig;
        }

        /* #11725: the connection below resolves the server's stored reference as this process, so the approved list is loaded first. */
        LoadSecretReferenceAllowListForCli(config, configPath);

        var problems = config.Validate();
        if (problems.Count > 0)
        {
            error.WriteLine("Configuration is invalid:");
            foreach (var problem in problems)
            {
                error.WriteLine("  - " + problem);
            }

            return DropXeSessionsExitCode.UsageOrConfig;
        }

        var targets = await ResolveValidationTargetsAsync(config, output, error, cancellationToken, DropXeSessionsRegistryWording);
        if (targets is null)
        {
            return DropXeSessionsExitCode.UsageOrConfig;
        }

        var matches = MatchDropXeSessionsTarget(targets, serverName!);
        if (matches.Count == 0)
        {
            error.WriteLine($"No monitored server named '{serverName}' is in the store's registry or the configuration. Nothing was changed.");
            if (targets.Count > 0)
            {
                const int listed = 20;
                error.WriteLine("Monitored servers: " + string.Join(", ", targets.Take(listed).Select(t => t.DisplayName))
                    + (targets.Count > listed ? $", and {targets.Count - listed} more." : "."));
            }

            error.WriteLine("For a server that is no longer configured, run --drop-xe-sessions --print-sql: it prints guarded DROP statements to run on the server yourself.");
            return DropXeSessionsExitCode.UsageOrConfig;
        }

        if (matches.Count > 1)
        {
            error.WriteLine($"'{serverName}' matches {matches.Count} servers; nothing was changed. Re-run with ONE server's full storage name:");
            foreach (var candidate in matches)
            {
                error.WriteLine($"  {candidate.DisplayName} ({candidate.StorageName})");
            }

            return DropXeSessionsExitCode.UsageOrConfig;
        }

        var server = matches[0];
        output.WriteLine();
        output.WriteLine($"PerformanceMonitor Darling - drop Extended Events sessions (--drop-xe-sessions{(dryRun ? " --dry-run" : string.Empty)})");
        output.WriteLine();

        if (server.IsPostgres)
        {
            output.WriteLine($"'{ServerFieldText.Escape(server.DisplayName)}' is a PostgreSQL target. It has no Extended Events sessions, so there is nothing to drop and nothing was connected to.");
            return DropXeSessionsExitCode.Success;
        }

        var facts = await (readStoreFacts ?? ReadXeCleanupStoreFactsAsync)(config, cancellationToken);

        IXeSessionCleanupTarget target;
        try
        {
            var ring = DarlingCliSealKey.OpenRingForSavedPasswords([server], config, DarlingConfig.ResolveConfigPath(configPath), null);
            target = await connect(server, targets, facts, ring, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            error.WriteLine($"Could not connect to '{ServerFieldText.Escape(server.DisplayName)}': {ex.Message}");
            error.WriteLine(DarlingXeSessionCleanup.PrintSqlHint);
            return DropXeSessionsExitCode.TargetUnavailable;
        }

        return await DarlingXeSessionCleanup.RunAsync(server.DisplayName, dryRun, target, output, error, cancellationToken, facts.InstallId);
    }

    /// <summary>What <c>--drop-xe-sessions</c> reads from the store before it connects (#4961): this install's id (<see cref="StoreInstallId.TryReadAsync(NpgsqlConnection, CancellationToken)"/>),
    /// the long-query schedule rows and each registration's last-known instance name.
    /// No id (store unreachable or empty) means the verb handles no install's sessions. Unknown schedules or names are read by the guards as "kept".</summary>
    private static async Task<XeCleanupStoreFacts> ReadXeCleanupStoreFactsAsync(DarlingConfig config, CancellationToken cancellationToken)
    {
        if (!TryBuildStoreConnectionString(config.Postgres, out var connectionString, out _) || string.IsNullOrWhiteSpace(connectionString))
        {
            return new XeCleanupStoreFacts(null, Note: "no store connection is configured");
        }

        try
        {
            await using var connection = PostgresTlsChainPolicy.CreateConnection(
                DarlingStoreConnection.PinSessionTimeZoneUtc(
                    DarlingStoreConnection.WithApplicationName(connectionString, DarlingManagedPostgres.CliApplicationName)));
            await connection.OpenAsync(cancellationToken);
            var installId = await StoreInstallId.TryReadAsync(connection, cancellationToken);

            IReadOnlyList<ScheduleOverride>? overrides = null;
            IReadOnlyDictionary<int, string>? names = null;
            try
            {
                overrides = await ReadLongQueryScheduleRowsAsync(connection, cancellationToken);
                names = await ReadInstanceNamesAsync(connection, cancellationToken);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                overrides = null;
                names = null;
            }

            return new XeCleanupStoreFacts(installId, overrides, names, installId is null ? "the store holds no install id" : null);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return new XeCleanupStoreFacts(null, Note: ex.Message);
        }
    }

    private static async Task<IReadOnlyList<ScheduleOverride>> ReadLongQueryScheduleRowsAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        var rows = new List<ScheduleOverride>();
        await using var command = new NpgsqlCommand(@"
SELECT cs.server_id, cs.collector_name, cs.frequency_minutes, cs.retention_days, cs.enabled, cs.databases
FROM config.config_collector_schedules AS cs
WHERE cs.collector_name = 'long_query_completions'", connection) { CommandTimeout = ServiceCommandDeadlines.CliStoreReadSeconds };
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new ScheduleOverride(
                reader.IsDBNull(0) ? null : reader.GetInt32(0),
                reader.GetString(1),
                reader.IsDBNull(2) ? null : reader.GetInt32(2),
                reader.IsDBNull(3) ? null : reader.GetInt32(3),
                reader.IsDBNull(4) ? null : reader.GetBoolean(4),
                reader.IsDBNull(5) ? null : reader.GetFieldValue<string[]>(5)));
        }

        return rows;
    }

    private static async Task<IReadOnlyDictionary<int, string>> ReadInstanceNamesAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        var carriers = new Dictionary<int, Dictionary<string, string>>();
        await using var command = new NpgsqlCommand(@"
SELECT cst.server_id, cst.collector_name, cst.state_value
FROM collect.collector_state AS cst
WHERE cst.state_key = $1
AND   cst.collector_name = ANY($2)", connection) { CommandTimeout = ServiceCommandDeadlines.CliStoreReadSeconds };
        command.Parameters.Add(new NpgsqlParameter { Value = ServerEpoch.IdentityStateKey });
        command.Parameters.Add(new NpgsqlParameter { Value = ServerEpoch.IdentityCarrierCollectors.ToArray() });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var serverId = reader.GetInt32(0);
            if (!carriers.TryGetValue(serverId, out var byCarrier))
            {
                carriers[serverId] = byCarrier = new Dictionary<string, string>(StringComparer.Ordinal);
            }

            byCarrier[reader.GetString(1)] = reader.GetString(2);
        }

        var names = new Dictionary<int, string>();
        foreach (var (serverId, byCarrier) in carriers)
        {
            /* The carriers in the order a reader tries them: the first whose state holds a name decides. */
            foreach (var carrier in ServerEpoch.IdentityCarrierCollectors)
            {
                if (byCarrier.TryGetValue(carrier, out var text)
                    && ServerEpoch.LastKnownName(new Dictionary<string, string> { [ServerEpoch.IdentityStateKey] = text }) is { } name)
                {
                    names[serverId] = name;
                    break;
                }
            }
        }

        return names;
    }
}
