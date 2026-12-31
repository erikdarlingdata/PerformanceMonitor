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
using System.Linq;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The logging-settings audit for a PostgreSQL target (#3607): per logging GUC a verdict, what it unlocks, the recommended
/// value and cost, and the remedy. A pure function over the stored <c>pg_settings</c> snapshot: no table, no schema rung.
/// <para><c>unknown</c> means the setting is not in the snapshot and nothing is inferred. <c>partial</c> means a threshold
/// filters. For some, such as <c>log_min_duration_statement</c>, the threshold is the recommendation, because logging every
/// statement is costly (#2565). A <c>partial</c> row's <c>cost_note</c> says which.</para>
/// <para>From <c>server_version_num</c> 19 <c>log_autovacuum_min_duration</c> covers vacuum only, so the autovacuum facet also
/// judges <c>log_autoanalyze_min_duration</c> (<see cref="Facet.Companion"/>).</para>
/// <para>Plan capture's settings are listed but not re-judged (<c>get_pg_plan_capture_readiness</c> judges them).
/// <c>lc_messages</c> matters to every row because the parsers match English text.</para>
/// <para>Hosting flavour comes from the provider's own GUCs in the snapshot (<c>rds.*</c>, <c>azure.*</c>, <c>cloudsql.*</c>, <c>alloydb.*</c>),
/// not the registry: a self-hosted server takes <c>ALTER SYSTEM</c> plus a reload, and a managed service refuses it.</para>
/// </summary>
public static class DarlingPgLoggingAudit
{
    /// <summary>The verdict vocabulary on the wire — the header says what each means.</summary>
    public const string Instrumented = "instrumented";
    public const string Partial = "partial";
    public const string Off = "off";
    public const string Unknown = "unknown";

    /// <summary>The tool that judges the plan-capture settings this audit only lists.</summary>
    public const string ReadinessTool = "get_pg_plan_capture_readiness";

    /// <param name="Setting">The GUC.</param>
    /// <param name="Value">The snapshot value verbatim, or null when the setting is not in it.</param>
    /// <param name="Unit">The unit <c>pg_settings</c> reports for a numeric setting.</param>
    /// <param name="DefaultValue">The compiled-in default, from the same snapshot.</param>
    /// <param name="Source">Where the value came from.</param>
    /// <param name="ChangeNeeds">Reload or restart, from the setting's context.</param>
    /// <param name="Verdict">One of the four constants above.</param>
    /// <param name="Unlocks">What telemetry the setting produces, and what this product has INSTEAD.</param>
    /// <param name="Consumer">The Darling family that reads the lines.</param>
    /// <param name="Recommended">The value to set.</param>
    /// <param name="CostNote">What the recommended value costs, and when to deviate from it.</param>
    /// <param name="Remedy">The change in the hosting flavour's syntax, or why none is needed.</param>
    /// <param name="ScopeNote">Set when a per-role or per-database override resolved, so the server-wide value may differ.</param>
    /// <param name="PendingRestart">The file and the running server disagree, so the value judged is the RUNNING one.</param>
    /// <param name="RestartNote">The consequence of <paramref name="PendingRestart"/>, null when the two agree.</param>
    /// <param name="Companion">The second setting the verdict rests on (<c>log_autoanalyze_min_duration</c> on PostgreSQL 19+),
    /// or null.</param>
    public sealed record Facet(
        string Setting,
        string? Value,
        string? Unit,
        string? DefaultValue,
        string? Source,
        string? ChangeNeeds,
        string Verdict,
        string Unlocks,
        string Consumer,
        string Recommended,
        string CostNote,
        string Remedy,
        string? ScopeNote,
        bool PendingRestart,
        string? RestartNote,
        CompanionSetting? Companion = null);

    /// <summary>A facet's second setting, shown as the snapshot holds it with its own verdict.</summary>
    /// <param name="Setting">The GUC.</param>
    /// <param name="Value">What the snapshot holds, verbatim, or null when the setting is not in it.</param>
    /// <param name="Unit">The unit <c>pg_settings</c> reports.</param>
    /// <param name="DefaultValue">The compiled-in default, from the same snapshot.</param>
    /// <param name="Source">Where the value came from.</param>
    /// <param name="Verdict">This setting's own verdict, judged by the same threshold rule as the facet's first.</param>
    public sealed record CompanionSetting(
        string Setting,
        string? Value,
        string? Unit,
        string? DefaultValue,
        string? Source,
        string Verdict);

    /// <summary>A plan-capture setting shown as observed, with the readiness facet that judges it.</summary>
    public sealed record ReadinessSetting(string Setting, string? Value, string? Source, string ReadinessFacet);

    /// <param name="CapturedAt">The snapshot's collection time — the one stamp every row shares.</param>
    /// <param name="Managed">True when the snapshot carries a managed service's own parameters.</param>
    /// <param name="HostingName">Who runs the server, in the words a reader sees.</param>
    /// <param name="HostingEvidence">What the flavour decision rested on.</param>
    /// <param name="Facets">One per judged setting, in the order an operator reaches for them.</param>
    /// <param name="JudgedByReadiness">The plan-capture settings, listed not judged.</param>
    public sealed record Result(
        DateTime CapturedAt,
        bool Managed,
        string HostingName,
        string HostingEvidence,
        IReadOnlyList<Facet> Facets,
        IReadOnlyList<ReadinessSetting> JudgedByReadiness);

    /// <summary>
    /// The settings this audit judges, in the order reported: statements first, then locks, spills, maintenance, checkpoints and connection churn.
    /// There is no causal chain between them, so the order is the reader's.
    /// </summary>
    public static readonly IReadOnlyList<string> JudgedSettings = new[]
    {
        "log_min_duration_statement",
        "log_lock_waits",
        "log_temp_files",
        "log_autovacuum_min_duration",
        "log_checkpoints",
        "log_connections",
        "log_disconnections",
    };

    /// <summary>The plan-capture settings listed for completeness, with the readiness facet owning each.</summary>
    public static readonly IReadOnlyList<(string Setting, string ReadinessFacet)> ReadinessSettings = new[]
    {
        ("shared_preload_libraries", "library_loaded"),
        ("auto_explain.log_min_duration", "capture_threshold"),
        ("log_line_prefix", "plan_attribution"),
        ("lc_messages", "message_locale"),
    };

    /// <summary>
    /// Judges one server's newest snapshot, the rows <see cref="DarlingPgLoggingAuditReader.GetNewestSnapshotAsync"/> returned. MUST be non-empty:
    /// an empty snapshot is the tool's <c>empty</c> or <c>not_collected</c> path.
    /// </summary>
    public static Result Audit(IReadOnlyList<DarlingPgLoggingAuditReader.PgLoggingSettingRow> snapshot)
    {
        ArgumentNullException.ThrowIfNull(snapshot);
        if (snapshot.Count == 0)
        {
            throw new ArgumentException("An empty snapshot cannot be audited; report it as not collected.", nameof(snapshot));
        }

        var byName = new Dictionary<string, DarlingPgLoggingAuditReader.PgLoggingSettingRow>(StringComparer.Ordinal);
        foreach (var row in snapshot)
        {
            /* First wins. The reader excludes session-scoped sources, so two rows for one name at one
               collection_time should not happen; if a store ever holds them, the audit must not throw over
               a duplicate the collector wrote. */
            byName.TryAdd(row.Name, row);
        }

        var capturedAt = snapshot.Max(r => r.CollectionTime);

        /* The hosting flavour, from evidence in the rows rather than from a registry token that cannot
           separate RDS from self-hosted. Counted so the response can say how much evidence there was. */
        int Named(string prefix) => byName.Keys.Count(n => n.StartsWith(prefix, StringComparison.Ordinal));
        var (rds, azure, cloudSql, alloyDb) = (Named("rds."), Named("azure."), Named("cloudsql."), Named("alloydb."));
        var hosting = rds > 0 ? Hosting.Aws
            : cloudSql + alloyDb > 0 ? Hosting.Google
            : azure > 0 ? Hosting.Azure
            : Hosting.SelfHosted;
        var hostingEvidence = hosting switch
        {
            Hosting.Aws => $"{CountText.Plural(rds, "rds.* parameter")} in the snapshot, which only RDS and Aurora carry - remedies are "
              + "worded for a parameter group, where ALTER SYSTEM is refused.",
            Hosting.Google => $"{CountText.Plural(cloudSql + alloyDb, alloyDb > 0 ? "alloydb.* or cloudsql.* parameter" : "cloudsql.* parameter")} in the snapshot, which only "
              + "Google Cloud SQL and AlloyDB carry - remedies are worded for database flags, because ALTER SYSTEM is refused.",
            Hosting.Azure => $"{CountText.Plural(azure, "azure.* parameter")} in the snapshot, which only Azure Database for PostgreSQL carries - remedies are "
              + "worded for server parameters, because ALTER SYSTEM is refused.",
            _ => "no rds.*, azure.*, cloudsql.* or alloydb.* parameter in the snapshot, so this is none of those services - remedies are worded as ALTER "
              + "SYSTEM plus a reload. If this server IS managed by a provider that hides its own parameters, "
              + "translate each remedy to that provider's parameter surface.",
        };

        var deadlockTimeout = Describe(byName, "deadlock_timeout");

        var facets = new List<Facet>(JudgedSettings.Count)
        {
            MinDurationStatement(byName, hosting),
            LockWaits(byName, hosting, deadlockTimeout),
            TempFiles(byName, hosting),
            AutovacuumMinDuration(byName, hosting),
            Checkpoints(byName, hosting),
            Connections(byName, hosting),
            Disconnections(byName, hosting),
        };

        /* #13228, #13238: Google and Azure hand out the log by the server's resource name or id, which this snapshot does not carry. */
        facets = hosting switch
        {
            Hosting.Azure => facets
                .Select(f => f with { Consumer = f.Consumer.TrimEnd() + " Darling reads this server's lines from the Azure server log files when its Azure resource id is set and logfiles.download_enable is on. Not on Azure HorizonDB." })
                .ToList(),
            Hosting.Google => facets
                .Select(f => f with { Consumer = f.Consumer.TrimEnd() + " Darling reads this server's lines from Google Cloud Logging when its Google resource name is set." })
                .ToList(),
            _ => facets,
        };

        var readiness = ReadinessSettings
            .Select(s => byName.TryGetValue(s.Setting, out var row)
                ? new ReadinessSetting(s.Setting, row.Setting, row.Source, s.ReadinessFacet)
                : new ReadinessSetting(s.Setting, null, null, s.ReadinessFacet))
            .ToList();

        var hostingName = hosting switch
        {
            Hosting.Aws => "managed (RDS/Aurora)",
            Hosting.Google => "managed (Google Cloud)",
            Hosting.Azure => "managed (Azure)",
            _ => "self-hosted",
        };
        return new Result(capturedAt, hosting != Hosting.SelfHosted, hostingName, hostingEvidence, facets, readiness);
    }

    /// <summary>Who runs the server, which decides where a setting is changed.</summary>
    private enum Hosting
    {
        SelfHosted,
        Aws,
        Azure,
        Google,
    }

    /* ───────────────────────── the facets ───────────────────────── */

    private static Facet MinDurationStatement(
        IReadOnlyDictionary<string, DarlingPgLoggingAuditReader.PgLoggingSettingRow> byName, Hosting hosting)
    {
        const string Setting = "log_min_duration_statement";
        var row = Find(byName, Setting);
        var threshold = Threshold(row);

        /* -1 off, 0 everything, N a threshold. The RECOMMENDED state is the threshold, and the verdict is
           still partial - the header says why: partial describes the lines, and this row's cost_note says
           the filter is the point. */
        var verdict = row is null ? Unknown
            : threshold is null ? Unknown
            : threshold < 0 ? Off
            : threshold == 0 ? Instrumented
            : Partial;

        var cost = verdict switch
        {
            Instrumented =>
                "0 logs every statement the server runs, with its text. That is the capture-everything shape "
                + "Measured for auto_explain at 31 percent of throughput and 772 MB of log in 20 seconds "
                + "(pgbench, 8 clients). The statement log at 0 emits one entry per statement exactly as "
                + "auto_explain at 0 does. The entries are smaller with no plan body, but there are no fewer of them. Move to a "
                + "millisecond threshold; the fast statements are the volume and nobody reads them.",
            Partial =>
                $"Statements faster than {threshold} ms write nothing, which is the intended trade: the slow "
                + "ones are the question and the fast ones are the volume. This is the recommended posture, "
                + "not a gap. To see a sample of the faster ones without the volume, log_min_duration_sample "
                + "with log_statement_sample_rate is the sampling form; it is a separate setting and not judged "
                + "here.",
            Off =>
                "Off costs nothing and records nothing: a 40-second statement cancelled by its client leaves "
                + "no trace anywhere but this log line. A threshold sized to the workload, well above the "
                + "normal statement time, so that only the outliers write, costs one line per outlier.",
            _ => UnknownNote(row),
        };

        return new Facet(
            Setting,
            row?.Setting, row?.Unit, row?.BootValue, row?.Source, ChangeNeeds(row),
            verdict,
            Unlocks: "One LOG line per execution that ran longer than the threshold, carrying the duration and "
                     + "the statement text. What this product has instead is pg_stat_statements through "
                     + "get_pg_top_queries: per-shape aggregates that can say a shape averages 200 ms and "
                     + "never that one execution took 40 seconds at 03:07: the log line is the only record "
                     + "of the individual slow execution.",
            Consumer: "SHIPPED - get_pg_log_events with family slow_statement stores one event per statement past the "
                      + "threshold: the duration, database, user, pid and time, the statement with every literal masked "
                      + "(the redaction pass plan capture applies, capped, withheld when it cannot be read to its end), "
                      + "and a keyed fingerprint. Bound parameter values from the DETAIL line are never stored. "
                      + "get_pg_top_queries is still the per-shape aggregate these lines sharpen.",
            Recommended: "A millisecond threshold sized to the workload, never 0. 1,000 is a common starting "
                         + "point on an OLTP workload; lower it as the volume proves tolerable. "
                         + "auto_explain.log_min_duration is the separate threshold for plans and is judged by "
                         + ReadinessTool + ".",
            CostNote: cost,
            Remedy: Remedy(Setting, "1000", row, hosting, verdict, alreadyRight: verdict == Partial),
            ScopeNote: ScopeNote(row),
            PendingRestart: row?.PendingRestart ?? false,
            RestartNote: RestartNote(row));
    }

    private static Facet LockWaits(
        IReadOnlyDictionary<string, DarlingPgLoggingAuditReader.PgLoggingSettingRow> byName, Hosting hosting,
        string deadlockTimeout)
    {
        const string Setting = "log_lock_waits";
        var row = Find(byName, Setting);
        var on = Bool(row);

        var verdict = row is null || on is null ? Unknown : on.Value ? Instrumented : Off;

        return new Facet(
            Setting,
            row?.Setting, row?.Unit, row?.BootValue, row?.Source, ChangeNeeds(row),
            verdict,
            Unlocks: $"A LOG line whenever a session waits longer than deadlock_timeout ({deadlockTimeout}) for a "
                     + "lock, naming the waiting process, the lock it wanted and the statement that wanted it. "
                     + "It is the engine's own record of lock waits. What this product has instead is get_pg_blocking "
                     + "from pg_blocking, which samples pg_locks and pg_stat_activity on a cadence: a wait that "
                     + "starts and ends between two samples is invisible to it and would be in this line.",
            Consumer: "SHIPPED - get_pg_log_events with family lock_wait stores one event per lock-wait line "
                      + "the server wrote, so a wait that starts and ends between two samples is still in it. "
                      + "get_pg_blocking is the sampled read, and its own response says how many samples its "
                      + "'no blocking' rests on.",
            Recommended: "on.",
            CostNote: verdict == Unknown ? UnknownNote(row)
                : "One line per wait longer than deadlock_timeout. That is negligible on a workload that is not "
                      + "already lock-bound, and on one that is, the volume is itself the finding. Do not lower "
                      + "deadlock_timeout to make this fire sooner: that is also how often the deadlock "
                      + "detector runs, and it is a lock-heavy operation in its own right.",
            Remedy: Remedy(Setting, "on", row, hosting, verdict, alreadyRight: verdict == Instrumented),
            ScopeNote: ScopeNote(row),
            PendingRestart: row?.PendingRestart ?? false,
            RestartNote: RestartNote(row));
    }

    private static Facet TempFiles(
        IReadOnlyDictionary<string, DarlingPgLoggingAuditReader.PgLoggingSettingRow> byName, Hosting hosting)
    {
        const string Setting = "log_temp_files";
        var row = Find(byName, Setting);
        var threshold = Threshold(row);

        var verdict = row is null ? Unknown
            : threshold is null ? Unknown
            : threshold < 0 ? Off
            : threshold == 0 ? Instrumented
            : Partial;

        var cost = verdict switch
        {
            Instrumented =>
                "0 logs every temporary file at the moment it is deleted, including the small ones. On a "
                + "workload whose sorts sit just over work_mem that is a line per spill, constantly; if that is "
                + "this server, set a kilobyte threshold (10240 is 10 MB) and accept that spills under it are "
                + "unseen. On most workloads 0 is cheap and is the recommendation.",
            Partial =>
                $"Temporary files under {threshold} kB write nothing. That is a deliberate trade for a workload "
                + "that spills small files constantly; if this server does not, 0 sees everything at little "
                + "cost. Per-event attribution works from whatever crosses the line either way.",
            Off =>
                "Off records nothing: the counters say a database spilled 4 GB in an hour and the log says "
                + "nothing about which statement did it or when. 0 costs one line per temp file; on a workload "
                + "that spills constantly a kilobyte threshold bounds it.",
            _ => UnknownNote(row),
        };

        return new Facet(
            Setting,
            row?.Setting, row?.Unit, row?.BootValue, row?.Source, ChangeNeeds(row),
            verdict,
            Unlocks: "One LOG line per temporary file, with its size and the statement that wrote it, "
                     + "per-event spill attribution. What this product has instead is the counter shadow of "
                     + "that: per-database temp_files / temp_bytes deltas (get_pg_database_stats, "
                     + "get_pg_database_trend) and per-shape temp_blks_* from pg_stat_statements "
                     + "(get_pg_top_queries). Between them you can know a database spilled and that a shape "
                     + "spills, never that this execution spilled 4 GB at 03:07, which is the question when a "
                     + "disk fills.",
            Consumer: "SHIPPED - get_pg_log_events with family temp_file stores one event per spilled "
                      + "file with its exact bytes and the fingerprint of the statement that spilled (the "
                      + "statement itself is never stored - plan capture's redaction pass runs first). "
                      + "get_pg_database_stats still carries the spill FINDING from the counters.",
            Recommended: "0 (every spill), or a kilobyte threshold on a workload that spills small files constantly.",
            CostNote: cost,
            Remedy: Remedy(Setting, "0", row, hosting, verdict, alreadyRight: verdict is Instrumented or Partial),
            ScopeNote: ScopeNote(row),
            PendingRestart: row?.PendingRestart ?? false,
            RestartNote: RestartNote(row));
    }

    /// <summary>The setting PostgreSQL 19 added for automatic analyze runs.</summary>
    private const string AutoanalyzeSetting = "log_autoanalyze_min_duration";

    /// <summary>The first <c>server_version_num</c> whose <c>log_autovacuum_min_duration</c> covers vacuum runs only.</summary>
    private const int SplitAutovacuumLoggingVersionNum = 190000;

    /// <summary>
    /// Whether the snapshot is from PostgreSQL 19 or later, which logs automatic analyze under its own setting. <c>server_version_num</c> decides,
    /// and a snapshot without a readable one falls back to the analyze setting's presence, which no earlier major has.
    /// </summary>
    private static bool LogsAnalyzeSeparately(
        IReadOnlyDictionary<string, DarlingPgLoggingAuditReader.PgLoggingSettingRow> byName)
    {
        var version = Threshold(Find(byName, "server_version_num"));
        return version is long num
            ? num >= SplitAutovacuumLoggingVersionNum
            : byName.ContainsKey(AutoanalyzeSetting);
    }

    private static string ThresholdVerdict(DarlingPgLoggingAuditReader.PgLoggingSettingRow? row, long? threshold) =>
        row is null ? Unknown
            : threshold is null ? Unknown
            : threshold < 0 ? Off
            : threshold == 0 ? Instrumented
            : Partial;

    /// <summary>
    /// One verdict for the two settings. Agreement is that verdict, an instrumented half beside one absent from the snapshot is <c>unknown</c>
    /// (the missing half is not inferred), and every other mix is <c>partial</c>.
    /// </summary>
    private static string CombineVerdicts(string vacuum, string analyze) =>
        vacuum == analyze ? vacuum
            : (vacuum == Instrumented && analyze == Unknown) || (vacuum == Unknown && analyze == Instrumented) ? Unknown
            : Partial;

    /// <summary>What one of the two settings means for the cost note, in a sentence about its own runs.</summary>
    private static string SplitHalfNote(
        string setting, string kind, string verdict, long? threshold, bool atDefault,
        DarlingPgLoggingAuditReader.PgLoggingSettingRow? row) => verdict switch
    {
        Instrumented => $"{setting} is 0, so every automatic {kind} run writes a line.",
        Partial => $"{setting} is {threshold} ms, so automatic {kind} runs shorter than that write nothing"
                   + (atDefault ? " (PostgreSQL's own ten-minute default, which on most tables is every run)." : "."),
        Off => $"{setting} is -1, so no automatic {kind} run writes a line.",
        _ => row is null
            ? $"{setting} is not in the stored snapshot, so nothing is claimed about automatic {kind} runs."
            : $"{setting} is in the stored snapshot with the value '{row.Setting}', which this audit cannot read as an integer, "
              + $"so nothing is claimed about automatic {kind} runs.",
    };

    private static Facet AutovacuumMinDuration(
        IReadOnlyDictionary<string, DarlingPgLoggingAuditReader.PgLoggingSettingRow> byName, Hosting hosting)
    {
        const string Setting = "log_autovacuum_min_duration";
        var row = Find(byName, Setting);
        var threshold = Threshold(row);

        var vacuumVerdict = ThresholdVerdict(row, threshold);

        /* PostgreSQL 19 split the logging: log_autovacuum_min_duration covers automatic VACUUM runs only and
           log_autoanalyze_min_duration (ten minutes by default) covers automatic ANALYZE runs. On 18 and
           below the first setting covers both and the facet is judged on it alone, exactly as it always was. */
        var split = LogsAnalyzeSeparately(byName);
        var analyzeRow = split ? Find(byName, AutoanalyzeSetting) : null;
        var analyzeThreshold = Threshold(analyzeRow);
        var analyzeVerdict = split ? ThresholdVerdict(analyzeRow, analyzeThreshold) : vacuumVerdict;

        var verdict = split ? CombineVerdicts(vacuumVerdict, analyzeVerdict) : vacuumVerdict;

        /* PostgreSQL 15 moved the default from -1 to 600000 (ten minutes). A server sitting on that default
           at a positive threshold is the shape worth naming: it sees only the outlier runs. The judgment is
           PostgreSQL's OWN - source = 'default' is the server saying nobody set it - and not a text
           comparison against boot_val. An administrator who writes 600000 into postgresql.conf has made a
           choice that happens to equal the boot value, and calling that choice a default would attribute it
           to inaction. get_pg_server_config asks a different question (what differs from the default, #7409)
           and so answers differently for that row. */
        var atDefault = row is not null && threshold > 0
            && string.Equals(row.Source, "default", StringComparison.Ordinal);

        var cost = verdict switch
        {
            Instrumented =>
                "0 logs every autovacuum and autoanalyze run. The line rate is the rate at which tables get "
                + "vacuumed, bounded by autovacuum_max_workers (three by default) each finishing one table before "
                + "starting the next. That is small on most servers, and the cheapest setting on this list for what it "
                + "returns. A database with thousands of tiny tables is the exception where a threshold earns "
                + "its place.",
            Partial =>
                $"Runs shorter than {threshold} ms write nothing."
                + (atDefault
                    ? " This is PostgreSQL's own default since 15 (ten minutes), and on most tables that is "
                      + "every run: a cost history that sees only the outliers cannot say what a normal run "
                      + "costs, which is the baseline the outliers are judged against. 0 is cheap here."
                    : " Whether that is the right cut depends on what you want the history for: outliers "
                      + "only, or a baseline of what a normal run costs. 0 is cheap here."),
            Off =>
                "Off records nothing about what any run cost. 0 costs one line per run, and the run rate is "
                + "bounded by the worker count, so the volume is small on all but a server with thousands of "
                + "tiny tables.",
            _ => UnknownNote(row),
        };

        if (split && verdict != Instrumented)
        {
            var analyzeAtDefault = analyzeRow is not null && analyzeThreshold > 0
                && string.Equals(analyzeRow.Source, "default", StringComparison.Ordinal);

            cost = "PostgreSQL 19 logs automatic vacuum runs and automatic analyze runs under separate settings, "
                   + $"and both have to be 0 for every run to write a line. "
                   + SplitHalfNote(Setting, "vacuum", vacuumVerdict, threshold, atDefault, row) + " "
                   + SplitHalfNote(AutoanalyzeSetting, "analyze", analyzeVerdict, analyzeThreshold, analyzeAtDefault, analyzeRow)
                   + " 0 is cheap for both: the run rate is bounded by the worker count, so the volume is small "
                   + "on all but a server with thousands of tiny tables.";
        }

        /* The settings the remedy sets: each half that is readable and not already at 0. A half that is not in
           the snapshot is not inferred, so no statement is offered for it. */
        var halves = split
            ? new[] { (Name: Setting, Row: row, Verdict: vacuumVerdict), (Name: AutoanalyzeSetting, Row: analyzeRow, Verdict: analyzeVerdict) }
            : new[] { (Name: Setting, Row: row, Verdict: vacuumVerdict) };
        var toSet = halves.Where(h => h.Verdict is Off or Partial).Select(h => (h.Name, h.Row)).ToList();
        var unreadableRow = halves.Where(h => h.Verdict == Unknown).Select(h => h.Row).FirstOrDefault();

        return new Facet(
            Setting,
            row?.Setting, row?.Unit, row?.BootValue, row?.Source, ChangeNeeds(row),
            verdict,
            Unlocks: (split
                         ? "One LOG line per automatic vacuum run (log_autovacuum_min_duration) or automatic analyze "
                           + "run (log_autoanalyze_min_duration) that took longer than its threshold"
                         : "One LOG line per autovacuum or autoanalyze run that took longer than the threshold")
                     + ": pages and tuples removed, buffer hits and misses, read and write rates, WAL usage and "
                     + "elapsed time, what the run cost. What this product has instead is pg_stat_user_tables "
                     + "through get_pg_autovacuum_health: whether autovacuum ran and when, never what it cost, "
                     + "so a run that takes 40 minutes of I/O in the business peak reads as healthy there.",
            Consumer: "SHIPPED - get_pg_log_events with family autovacuum stores one event per completed "
                      + "run with its duration, pages, tuples, buffers and WAL lifted, and get_pg_autovacuum_health "
                      + "shows them per table as recent_runs beside the whether-it-ran catalog half.",
            Recommended: split
                ? "0 for both log_autovacuum_min_duration and log_autoanalyze_min_duration (every run)."
                : "0 (every run).",
            CostNote: cost,
            Remedy: verdict == Unknown
                ? Remedy(Setting, "0", unreadableRow, hosting, verdict, alreadyRight: false)
                : Remedy(toSet, "0", hosting, alreadyRight: verdict == Instrumented),
            ScopeNote: ScopeNote(row),
            PendingRestart: row?.PendingRestart ?? false,
            RestartNote: RestartNote(row),
            Companion: split
                ? new CompanionSetting(
                    AutoanalyzeSetting, analyzeRow?.Setting, analyzeRow?.Unit, analyzeRow?.BootValue, analyzeRow?.Source,
                    analyzeVerdict)
                : null);
    }

    private static Facet Checkpoints(
        IReadOnlyDictionary<string, DarlingPgLoggingAuditReader.PgLoggingSettingRow> byName, Hosting hosting)
    {
        const string Setting = "log_checkpoints";
        var row = Find(byName, Setting);
        var on = Bool(row);

        var verdict = row is null || on is null ? Unknown : on.Value ? Instrumented : Off;

        return new Facet(
            Setting,
            row?.Setting, row?.Unit, row?.BootValue, row?.Source, ChangeNeeds(row),
            verdict,
            Unlocks: "A LOG line per checkpoint with what it did: buffers written, files synced, write, sync "
                     + "and total time, WAL distance, the cause side of a checkpoint I/O storm, per "
                     + "checkpoint. What this product has instead is get_pg_write_stats over the checkpointer "
                     + "counters: timed versus requested and buffers written across a window, never the "
                     + "duration of one checkpoint.",
            Consumer: "SHIPPED - get_pg_log_events with family checkpoint stores the checkpoint lines the "
                      + "server wrote, one event per line, as recognised but not parsed into fields. "
                      + "get_pg_write_stats still reads the checkpoint counters for timed versus requested.",
            Recommended: "on. PostgreSQL 15 made it the default.",
            CostNote: verdict == Unknown ? UnknownNote(row)
                : "One or two lines per checkpoint, and a checkpoint happens at most every "
                      + "checkpoint_timeout (five minutes by default) unless something requests one. That is "
                      + "negligible."
                      /* #13898: a source of default means that nobody set it. */
                      + (string.Equals(row?.Source, "default", StringComparison.Ordinal)
                          ? string.Empty
                          : " A server reporting off has it set that way in a file or parameter group, "
                            + "or is on a major before 15 where off was the default."),
            Remedy: Remedy(Setting, "on", row, hosting, verdict, alreadyRight: verdict == Instrumented),
            ScopeNote: ScopeNote(row),
            PendingRestart: row?.PendingRestart ?? false,
            RestartNote: RestartNote(row));
    }

    private static Facet Connections(
        IReadOnlyDictionary<string, DarlingPgLoggingAuditReader.PgLoggingSettingRow> byName, Hosting hosting)
    {
        const string Setting = "log_connections";
        var row = Find(byName, Setting);

        /* A boolean through PostgreSQL 17 and a STRING LIST in 18 (receipt, authentication, authorization,
           setup_durations, all), where on/true/yes/1 still mean all and the empty string means off. Measured
           on 18.4: the value is stored verbatim as written - 'on', 'true', '1', 'all', 'receipt,authentication'
           - so this reads any non-empty, non-false value as producing lines and shows the value itself. */
        var verdict = row is null ? Unknown
            : ConnectionLogging(row.Setting) is bool on ? (on ? Instrumented : Off)
            : Unknown;

        return new Facet(
            Setting,
            row?.Setting, row?.Unit, row?.BootValue, row?.Source, ChangeNeeds(row),
            verdict,
            Unlocks: "A LOG line per connection as it is received, authenticated and authorized, the only "
                     + "record of connection churn and of who a FATAL authentication failure was. What this "
                     + "product has instead is pg_stat_database's numbackends, a gauge, and its sessions "
                     + "counter, a cumulative total: neither says who connected when, or that 400 connections "
                     + "arrived in the minute before the incident.",
            Consumer: "SHIPPED - get_pg_log_events with family connection stores one event per connection "
                      + "line the server wrote, so connection churn is in it with the time it happened (a failed "
                      + "authentication is FATAL and lands in family error, whatever this setting says). "
                      + "pg_stat_database's numbackends and sessions counters stay the "
                      + "gauge and the cumulative total.",
            Recommended: "on (PostgreSQL 18: 'all', or a list such as receipt,authentication).",
            CostNote: verdict == Unknown ? UnknownNote(row)
                : "On a pooled workload connections are rare and this costs nothing. On an unpooled one, a "
                      + "connection per request, it is a line per request, and that volume is itself the "
                      + "finding: the pool that is missing. On 18 the list form narrows the lines to the "
                      + "stages you want.",
            Remedy: Remedy(Setting, "on", row, hosting, verdict, alreadyRight: verdict == Instrumented),
            ScopeNote: ScopeNote(row),
            PendingRestart: row?.PendingRestart ?? false,
            RestartNote: RestartNote(row));
    }

    private static Facet Disconnections(
        IReadOnlyDictionary<string, DarlingPgLoggingAuditReader.PgLoggingSettingRow> byName, Hosting hosting)
    {
        const string Setting = "log_disconnections";
        var row = Find(byName, Setting);
        var on = Bool(row);

        var verdict = row is null || on is null ? Unknown : on.Value ? Instrumented : Off;

        return new Facet(
            Setting,
            row?.Setting, row?.Unit, row?.BootValue, row?.Source, ChangeNeeds(row),
            verdict,
            Unlocks: "A LOG line per session end with the session's duration. It is the half that turns connection "
                     + "lines into session lifetimes, so a churning application shows as thousands of "
                     + "two-second sessions rather than as a connection count that looks stable.",
            Consumer: "SHIPPED - get_pg_log_events with family connection stores one event per disconnection "
                      + "line the server wrote, with the session's duration, beside the lines log_connections "
                      + "writes.",
            Recommended: "on, together with log_connections.",
            CostNote: verdict == Unknown ? UnknownNote(row)
                : "The same profile as log_connections: one line per session end, nothing on a pooled "
                      + "workload, a line per request on an unpooled one.",
            Remedy: Remedy(Setting, "on", row, hosting, verdict, alreadyRight: verdict == Instrumented),
            ScopeNote: ScopeNote(row),
            PendingRestart: row?.PendingRestart ?? false,
            RestartNote: RestartNote(row));
    }

    /* ───────────────────────── shared pieces ───────────────────────── */

    private const string NotInSnapshot =
        "This setting is not in the stored snapshot, so nothing is claimed about it, not inferred from the "
        + "default, not inferred from the major version. get_pg_server_config shows what the snapshot holds.";

    /// <summary>
    /// The two ways a verdict is <c>unknown</c>, told apart on the row: the setting is absent from the snapshot, or present with a value this audit
    /// cannot read as the boolean or integer PostgreSQL renders. The second is close to unreachable, but "not in the snapshot" about a present row would be false.
    /// </summary>
    private static string UnknownNote(DarlingPgLoggingAuditReader.PgLoggingSettingRow? row) => row is null
        ? NotInSnapshot
        : $"This setting is in the stored snapshot but its value '{row.Setting}' is not one this audit can read "
          + "as the boolean or integer PostgreSQL renders for it, so nothing is claimed about it. "
          + "get_pg_server_config shows the raw row; if this recurs, the collector's rendering has changed "
          + "and the audit's parse needs to learn it.";

    private static DarlingPgLoggingAuditReader.PgLoggingSettingRow? Find(
        IReadOnlyDictionary<string, DarlingPgLoggingAuditReader.PgLoggingSettingRow> byName, string name) =>
        byName.TryGetValue(name, out var row) ? row : null;

    /// <summary>A setting's value with its unit, for prose — <c>1000 ms</c> — or a plain statement that
    /// the snapshot does not have it.</summary>
    private static string Describe(
        IReadOnlyDictionary<string, DarlingPgLoggingAuditReader.PgLoggingSettingRow> byName, string name)
    {
        var row = Find(byName, name);
        if (row?.Setting is null)
        {
            return "not in the snapshot";
        }

        return string.IsNullOrEmpty(row.Unit) ? row.Setting : $"{row.Setting} {row.Unit}";
    }

    /// <summary>
    /// The integer a threshold GUC holds. <c>pg_settings.setting</c> renders integers in the base unit with no suffix, so this is a plain parse.
    /// Anything else is null and the caller says <c>unknown</c>.
    /// </summary>
    private static long? Threshold(DarlingPgLoggingAuditReader.PgLoggingSettingRow? row)
    {
        /* A block body, not an expression with a property pattern: a C# member scan
           reads a `{ }` pattern as the member's body and stops short, which strands everything after it. */
        var text = row?.Setting;
        if (text is null)
        {
            return null;
        }

        return long.TryParse(text.Trim(), NumberStyles.Integer, CultureInfo.InvariantCulture, out var value)
            ? value
            : null;
    }

    /// <summary>The spellings PostgreSQL accepts for a boolean GUC, as <c>pg_settings</c> renders them.</summary>
    private static bool? Bool(DarlingPgLoggingAuditReader.PgLoggingSettingRow? row) => BoolText(row?.Setting);

    private static bool? BoolText(string? text)
    {
        if (text is null)
        {
            return null;
        }

        switch (text.Trim().ToLowerInvariant())
        {
            case "on":
            case "true":
            case "yes":
            case "1":
                return true;
            case "off":
            case "false":
            case "no":
            case "0":
                return false;
            default:
                return null;
        }
    }

    /// <summary>
    /// <c>log_connections</c> across the 17/18 boundary: the boolean spellings first, then the 18 list —
    /// empty is off, anything else non-empty is a stage list and produces lines.
    /// </summary>
    internal static bool? ConnectionLogging(string? text)
    {
        if (text is null)
        {
            return null;
        }

        if (BoolText(text) is bool asBool)
        {
            return asBool;
        }

        return text.Trim().Length > 0;
    }

    /// <summary>Reload or restart, from the GUC's context — the fact <c>get_pg_server_config</c> already
    /// exposes as <c>requires_restart_to_change</c>, worded for a remedy.</summary>
    private static string? ChangeNeeds(DarlingPgLoggingAuditReader.PgLoggingSettingRow? row) => row?.Context switch
    {
        null => null,
        "postmaster" => "restart",
        "superuser-backend" or "backend" => "reload; applies to connections opened after it",
        _ => "reload",
    };

    /// <summary>
    /// A per-role or per-database override resolved on the MONITORING connection is not the server's value, as for <c>lc_messages</c> in the readiness
    /// collector. A log line is written under THAT backend's resolved value.
    /// </summary>
    private static string? ScopeNote(DarlingPgLoggingAuditReader.PgLoggingSettingRow? row) => row?.Source switch
    {
        "user" or "database" or "database user" =>
            $"source is '{row.Source}': this value came from a per-role or per-database override that the "
            + "monitoring connection resolved, so the server-wide value may differ, and every other backend "
            + "logs under its own resolved value. get_pg_server_config shows the setting's source; a scoped RESET "
            + "(ALTER DATABASE ... RESET, or the same statement for a role) removes the override.",
        _ => null,
    };

    /// <summary>
    /// <c>pending_restart</c> is the one row where the value judged is provably NOT the value the server will have. The remedy is written against
    /// the running value and a restart may deliver a different one. <c>pg_settings</c> does not carry the file's value, so the note says the
    /// disagreement exists and where to look, without guessing the direction.
    /// </summary>
    private static string? RestartNote(DarlingPgLoggingAuditReader.PgLoggingSettingRow? row)
    {
        /* A block body for the reason Threshold has one: a `{ }` property pattern reads as the member's
           body to a C# member scan. */
        if (row is null || !row.PendingRestart)
        {
            return null;
        }

        return "pending_restart is true: the configuration file already holds a different value for this setting "
               + "and the running server has not restarted, so the value judged here is the running one and it "
               + "changes at the next restart with no deployment to explain it. pg_settings does not carry the "
               + "file's value, so which way it changes is not knowable from here. Read the file, or "
               + "get_pg_server_config's pending_restart_settings, before acting on this row's remedy.";
    }

    /// <summary>
    /// The change in the hosting flavour's syntax, or the reason none is needed. <c>alreadyRight</c> is the caller's judgment that the current value
    /// is the recommended posture (for a threshold setting that can be <c>partial</c>), so the remedy never says to change a right value.
    /// </summary>
    private static string Remedy(
        string setting, string recommendedLiteral,
        DarlingPgLoggingAuditReader.PgLoggingSettingRow? row, Hosting hosting, string verdict, bool alreadyRight)
    {
        if (verdict == Unknown)
        {
            return row is null
                ? "No remedy is offered for a setting the snapshot does not hold: check get_pg_server_config, "
                  + "and if the collector is running, the next hourly snapshot will carry it."
                : "No remedy is offered for a value this audit could not read: get_pg_server_config shows the "
                  + "raw row, and the remedy depends on what it actually says.";
        }

        return Remedy(new[] { (setting, row) }, recommendedLiteral, hosting, alreadyRight);
    }

    /// <summary>
    /// The change for one or more settings that take the same value, in one statement list, so a facet resting on two settings reaches both with one
    /// reload. The restart and per-backend notes apply when any of the settings needs them.
    /// </summary>
    private static string Remedy(
        IReadOnlyList<(string Setting, DarlingPgLoggingAuditReader.PgLoggingSettingRow? Row)> settings,
        string recommendedLiteral, Hosting hosting, bool alreadyRight)
    {
        if (alreadyRight)
        {
            return "No change needed. The current value is the recommended posture. cost_note says what "
                   + "it does and does not write.";
        }

        var restart = settings.Any(s => string.Equals(s.Row?.Context, "postmaster", StringComparison.Ordinal));
        var perBackend = settings.Any(s => s.Row?.Context is "superuser-backend" or "backend");

        var changes = string.Join(" and ", settings.Select(s => $"{s.Setting} = {recommendedLiteral}"));
        if (hosting is Hosting.Google or Hosting.Azure)
        {
            return $"Set {changes} as {(hosting == Hosting.Google ? "a database flag on the instance (console, gcloud or API)" : "a server parameter (portal or az CLI)")}. "
                   + "ALTER SYSTEM is refused there. "
                   + (restart
                       ? "This setting needs a restart."
                       : "This setting applies without a restart" + (perBackend ? ", to connections opened after it." : "."));
        }

        if (hosting == Hosting.Aws)
        {
            return $"Set {changes} in the DB parameter group and apply it. On Aurora the "
                   + "cluster parameter group covers every instance and an instance-level group overrides it "
                   + "per instance. ALTER SYSTEM is refused on RDS and Aurora. "
                   + (restart
                       ? "This is a static parameter and needs a reboot."
                       : "This is a dynamic parameter and applies without a reboot"
                         + (perBackend ? ", to connections opened after it." : "."));
        }

        return string.Concat(settings.Select(s => $"ALTER SYSTEM SET {s.Setting} = {recommendedLiteral}; "))
               + "SELECT pg_reload_conf(); "
               + (restart
                   ? "Then restart: this parameter's context is postmaster and a reload does not apply it."
                   : "This is a reload, not a restart"
                     + (perBackend
                         ? "; sessions already open keep their value and new connections take the new one."
                         : "."));
    }
}
