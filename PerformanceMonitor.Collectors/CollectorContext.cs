/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Text;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Host-supplied context a collector definition runs under: the server identity and collection
/// timestamp the host stamps on every row, the delta calculator, and host-configured filters.
/// </summary>
public sealed class CollectorContext
{
    private static readonly IReadOnlySet<string> s_emptySet = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

    /// <summary>
    /// The empty <see cref="State"/> — what a host passes for a definition that declares no state keys
    /// (so it ran no state query), and what a definition sees when nothing has been stored yet.
    /// </summary>
    public static readonly IReadOnlyDictionary<string, string> NoState =
        new Dictionary<string, string>(StringComparer.Ordinal);

    /// <summary>The empty <see cref="Measurements"/> a host passes for a run that never reached a definition's read (the <c>AppliesTo</c> early-out, an empty enumeration, a cycle the wall-clock budget abandoned).</summary>
    public static readonly IReadOnlyList<CollectorMeasurement> NoMeasurements =
        Array.Empty<CollectorMeasurement>();

    public required int ServerId { get; init; }

    public required string ServerName { get; init; }

    /// <summary>UTC timestamp the host stamps as collection_time; definitions pass it to delta calls.</summary>
    public required DateTime CollectionTime { get; init; }

    public required ICollectorDeltaCalculator Deltas { get; init; }

    /// <summary>Target-server facts the definition may branch on (engine edition, etc.).</summary>
    public CollectorTargetInfo Target { get; init; } = new();

    /// <summary>
    /// The most recent already-collected value of the definition's <c>WatermarkColumn</c>, fetched by the host from its store
    /// before the query is built. Null when the definition declares no watermark or nothing was collected yet. Settable because
    /// the host re-fetches it per database inside the Azure per-database loop (for a <c>PerDatabaseWatermarkColumn</c>) and per
    /// item inside the enumeration loop (see <see cref="CurrentDatabaseName"/> and <see cref="EnumerationProbeResult"/>).
    /// </summary>
    public DateTime? Watermark { get; set; }

    /// <summary>
    /// How far back an event collector (blocked process reports, long query completions, system_health events) reads when
    /// <see cref="Watermark"/> is null: on its first run, and on a run whose watermark read failed. Such a run can store again an
    /// event the store already holds, so Lite's event reads look this far back before a window's start to find the first copy
    /// (<c>StoredEventCopies</c>). The collectors and that read share this one value.
    /// </summary>
    public static readonly TimeSpan EventFallbackWindow = TimeSpan.FromMinutes(10);

    /// <summary>
    /// Which of the definition's two watermark columns <see cref="Watermark"/> was read from (#3778): true when the host resolved
    /// it from <c>UtcWatermarkColumn</c> (a UTC instant), false when it came from <c>WatermarkColumn</c>, which for the one
    /// definition that declares both is a LOCAL wall-clock stamp off pre-rung rows. False whenever <see cref="Watermark"/> is null.
    ///
    /// <para>A definition that dedups client-side must not compare stamps across frames (V134).
    /// <c>CpuUtilizationCollector.ReadAsync</c> compares the UTC twin against a UTC watermark and the local stamp against a local
    /// one, so the autumn fall-back hour dedups correctly.</para>
    ///
    /// <para>Init-only, unlike <see cref="Watermark"/>: the per-database and per-item refreshes read the declared column alone and
    /// would leave this flag stale for a definition that declared a UTC twin with a <c>PerDatabaseWatermarkColumn</c>. None
    /// does (<c>CpuUtilizationCollectorDefinitionTests</c>). Such a definition needs the refreshes to carry the pair.</para>
    /// </summary>
    public bool WatermarkFromUtcColumn { get; init; }

    /// <summary>
    /// The database the host's Azure per-database loop is currently reading, set per iteration (null outside that loop). The XE
    /// collectors use it as the authoritative <c>database_name</c>: a database-scoped session only captures its own database,
    /// and a row with a null database_name never advances its database's watermark, so it would re-insert every cycle until it
    /// aged out of the ring buffer.
    /// </summary>
    public string? CurrentDatabaseName { get; set; }

    /// <summary>
    /// The ring-buffer <c>max_events_limit</c> the host's setting asks for (#8146). The loss note flags a session whose own limit
    /// is below it, because a session keeps the limit it was created with. Unset is <see cref="RingBufferTarget.DefaultMaxEvents"/>.
    /// </summary>
    public long RingBufferMaxEvents { get; init; } = RingBufferTarget.DefaultMaxEvents;

    /// <summary>
    /// True when this server's registration is an Azure SQL Database logical server, where the deadlock session is
    /// per-database and loss accounting does not apply (#8146).
    /// </summary>
    public bool AzureRegistrationIsLogicalServer { get; init; }

    /// <summary>
    /// Extension name to the schema it was created in, read from <c>pg_catalog.pg_extension</c> on the connection about to run the
    /// query (#6143). Null until the host has read it. The per-database path reads it again per database.
    /// </summary>
    public IReadOnlyDictionary<string, string>? PgExtensionSchemas { get; set; }

    /// <summary>
    /// Extension name to its <c>pg_extension.extversion</c>, read with <see cref="PgExtensionSchemas"/> (#6206). Null until read,
    /// and an extension not created in this database has no entry. A collector whose columns depend on the catalog version (the
    /// stock <c>pg_stat_statements</c> view renamed its time columns at 1.8) picks its query from this, and falls back to the
    /// server major when it is missing.
    /// </summary>
    public IReadOnlyDictionary<string, string>? PgExtensionVersions { get; set; }

    /// <summary>
    /// Names of functions that <c>pg_buffercache</c> owns, read from <c>pg_proc</c> and <c>pg_depend</c> with
    /// <see cref="PgExtensionSchemas"/> (#9508). Null until read. A query that names a missing function fails at parse time, so
    /// the choice is made from <c>pg_proc</c> before the query is built, not from the extension's catalog version.
    /// </summary>
    public IReadOnlySet<string>? PgExtensionMemberFunctions { get; set; }

    /// <summary>True when <paramref name="functionName"/> is one the host found owned by the extension; false when it was not found or not read.</summary>
    public bool PgExtensionHasFunction(string functionName) =>
        PgExtensionMemberFunctions is not null && PgExtensionMemberFunctions.Contains(functionName);

    /// <summary>The pool-size cap for <c>pg_buffer_usage</c>, in buffers (#9508). Null is <see cref="PgBufferUsageCollector.PoolCapBuffers"/>. A test uses a small cap instead of building a 16 GB pool.</summary>
    public long? PgBufferUsagePoolCapBuffers { get; set; }

    /// <summary>The <c>extversion</c> of <paramref name="extensionName"/> in the connected database, or null when not read or not created.</summary>
    public string? PgExtensionVersion(string extensionName) =>
        PgExtensionVersions is not null && PgExtensionVersions.TryGetValue(extensionName, out var version) ? version : null;

    /// <summary>
    /// The schema of <paramref name="extensionName"/>, quoted as an identifier, for collector SQL to name the extension's objects
    /// with (#6143). Monitoring connections pin search_path to pg_catalog, so an unqualified extension object would not resolve.
    /// An extension the host did not find gives <c>pg_catalog</c>, never <c>public</c>, because another role's same-named
    /// function or view in <c>public</c> must not be reached. A collector that declares the extension
    /// (<see cref="ICollectorSchemaInfo.RequiredPgExtensions"/>) does not get that far: it records the missing-extension outcome
    /// itself (#6888), because the failed query would put an ERROR line in the monitored server's log. A failed lookup fails the run.
    /// </summary>
    public string PgExtensionSchema(string extensionName) =>
        PgExtensionSchemas is not null && PgExtensionSchemas.TryGetValue(extensionName, out var schema)
            ? PgIdentifier.Quote(schema)
            : "pg_catalog";

    /// <summary>
    /// The Aurora built-in functions collector SQL calls (#6143). <see cref="PgFunctionSchema"/> names each one by a
    /// schema read from <c>pg_catalog.pg_proc</c> at run time.
    /// </summary>
    public static IReadOnlyList<string> AuroraFunctionNames { get; } = new[]
    {
        "aurora_version", "aurora_stat_statements", "aurora_stat_system_waits", "aurora_stat_wait_type",
        "aurora_stat_wait_event",
    };

    /// <summary>
    /// Function name to the schema it was found in (#6143), for the Aurora built-ins in <see cref="AuroraFunctionNames"/>. Filled
    /// only from <see cref="ChoosePgFunctionSchemas"/>, so every value is <c>pg_catalog</c> or the schema pg_stat_statements was
    /// created in. Null until the host has read it.
    /// </summary>
    public IReadOnlyDictionary<string, string>? PgFunctionSchemas { get; set; }

    /// <summary>
    /// The schema of an Aurora built-in function, quoted as an identifier (#6143). A function the host did not find
    /// gives <c>pg_catalog</c>: on a server that is not Aurora the call fails there as it always did.
    /// </summary>
    public string PgFunctionSchema(string functionName) => QuotePgFunctionSchema(PgFunctionSchemas, functionName);

    /// <summary><see cref="PgFunctionSchema"/> over a map from <see cref="ChoosePgFunctionSchemas"/>, for a host that
    /// has no context at hand (the connect-time Aurora probe).</summary>
    public static string QuotePgFunctionSchema(IReadOnlyDictionary<string, string>? schemas, string functionName) =>
        schemas is not null && schemas.TryGetValue(functionName, out var schema)
            ? PgIdentifier.Quote(schema)
            : "pg_catalog";

    /// <summary>
    /// The one Aurora function the pg_stat_statements extension ships (#6143), and the argument types the collector calls it with.
    /// It is the only Aurora built-in that can live outside <c>pg_catalog</c>: in the schema the extension was created in.
    /// </summary>
    public const string StatementsExtensionAuroraFunction = "aurora_stat_statements";

    /// <summary>
    /// <see cref="StatementsExtensionAuroraFunction"/>'s argument types as <c>pg_catalog.oidvectortypes</c> prints
    /// them: the collector calls <c>aurora_stat_statements(false)</c>.
    /// </summary>
    public const string StatementsExtensionAuroraFunctionArguments = "boolean";

    /// <summary>
    /// Picks the schema for each function from the (function, schema) rows <c>pg_catalog.pg_proc</c> returned (#6143).
    /// <c>pg_catalog</c> is accepted for every function and wins when a function is in both.
    /// <paramref name="statementsExtensionSchema"/> (null when pg_stat_statements is not created) is accepted only for
    /// <see cref="StatementsExtensionAuroraFunction"/>. A row in any other schema, or for another function in the extension's
    /// schema, is ignored whatever the query said.
    /// </summary>
    public static IReadOnlyDictionary<string, string> ChoosePgFunctionSchemas(
        IEnumerable<(string Function, string Schema)> rows, string? statementsExtensionSchema)
    {
        ArgumentNullException.ThrowIfNull(rows);
        var chosen = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var (function, schema) in rows)
        {
            if (string.Equals(schema, "pg_catalog", StringComparison.Ordinal))
            {
                chosen[function] = schema;
            }
            else if (statementsExtensionSchema is not null
                     && string.Equals(function, StatementsExtensionAuroraFunction, StringComparison.Ordinal)
                     && string.Equals(schema, statementsExtensionSchema, StringComparison.Ordinal)
                     && !chosen.ContainsKey(function))
            {
                chosen[function] = schema;
            }
        }

        return chosen;
    }

    /// <summary>
    /// The most recent already-collected value of the definition's <c>NumericWatermarkColumn</c>, fetched by the host from its
    /// store before the query is built: the numeric (bigint) twin of <see cref="Watermark"/>, for collectors that dedup on a
    /// monotonic identity column rather than a timestamp (job_history's <c>sysjobhistory.instance_id</c>, which survives
    /// server-side purges). Null when the definition declares none or nothing was collected yet.
    /// </summary>
    public long? NumericWatermark { get; init; }

    /// <summary>
    /// Set by the host ONLY when the definition's <c>WatermarkColumn</c> came back null (the hot store is empty): true when a
    /// prior SUCCESS row for this collector and server exists in collection_log. It tells a TRUE first run (collect all history)
    /// from a hot store emptied by retention or archival (a BOUNDED recent window), so default_trace_events does not re-read .trc
    /// files whose events are in Lite's parquet archive, which <c>v_default_trace_events</c> UNIONs without dedup. Only
    /// default_trace_events and job_history consult it.
    /// </summary>
    public bool HasCollectedBefore { get; init; }

    /// <summary>
    /// The per-server collector state the host loaded from its store for the keys this definition declared in <c>StateKeys</c>,
    /// the sibling of <see cref="Watermark"/> for state no MAX() over the collected rows can produce. Empty when the definition
    /// declares no keys, nothing is stored yet, or the state read failed, so a definition MUST treat "absent" as its conservative
    /// path: a first run, a restarted host and a broken store all look like that.
    /// </summary>
    public IReadOnlyDictionary<string, string> State { get; init; } = NoState;

    /// <summary>
    /// State the definition wants persisted for the NEXT cycle, written during this cycle (typically in <c>ReadAsync</c>, from a
    /// value the query returned) and upserted by the host once the cycle completes, so a cycle that collected zero rows still
    /// records what it observed. Nothing is written for a cycle that threw, and the next run takes its conservative path. The
    /// other context members a definition writes back are <see cref="PerItemTextBudgetExceeded"/> with
    /// <see cref="PerItemTextBytesShipped"/>/<see cref="PerItemShippedBoundary"/>, and <see cref="CatchupClampApplied"/>.
    /// </summary>
    public Dictionary<string, string> PendingState { get; } = new(StringComparer.Ordinal);

    /// <summary>
    /// State a definition stages for the ITEM it is reading right now (one database of a per-database run, or the single item of a
    /// server-scoped one), keyed like <see cref="PendingState"/>.
    ///
    /// <para><b>Saved only if this item's rows were written.</b> The host lands it into <see cref="PendingState"/> after the
    /// item's read AND write both succeed and drops it when either throws. A definition that records how far it has read (a cursor,
    /// a ring-buffer position) must stage it here, never in <see cref="PendingState"/>: the per-database loops save
    /// <see cref="PendingState"/> as long as a sibling succeeded, so a value written there would advance past rows no one stored.</para>
    ///
    /// <para>The host clears it before each item's read. Landing and dropping go through <see cref="LandStagedItemState"/> and
    /// <see cref="DropStagedItemState"/>.</para>
    /// </summary>
    public Dictionary<string, string> StagedItemState { get; } = new(StringComparer.Ordinal);

    /// <summary>
    /// #8146: measurements a definition records for the ITEM it is reading right now, under the rule of <see cref="StagedItemState"/>:
    /// they reach <see cref="Measurements"/> only when the host lands the item. For a count that describes the same span as a
    /// staged position (the ring-buffer loss since the staged prior): a database whose write fails keeps its prior, so the next
    /// run counts those events again and they must not also stay on this run's note. Other measurements go through <see cref="Measure"/>.
    /// </summary>
    public StagedMeasurements StagedItemMeasurements { get; } = new();

    /// <summary>
    /// #8146: the long-query definition's request to recreate this install's own session for the ITEM it is reading
    /// (<see cref="LongQuerySessionRecreate.StageWhenBelowSetting"/>), under the rule of <see cref="StagedItemState"/>: it reaches
    /// <see cref="SessionRecreates"/> only when the host lands the item, so the session is not dropped before its events were written.
    /// </summary>
    public LongQuerySessionRecreateRequest? StagedItemSessionRecreate { get; set; }

    private readonly List<LongQuerySessionRecreateRequest> _sessionRecreates = new();

    /// <summary>
    /// #8146: the recreate requests of the items this run landed. The host acts on them after the run's rows and state are
    /// stored, and never fails the run over them.
    /// </summary>
    public IReadOnlyList<LongQuerySessionRecreateRequest> SessionRecreates => _sessionRecreates;

    /// <summary>Moves everything staged for the current item into <see cref="PendingState"/>,
    /// <see cref="Measurements"/> and <see cref="SessionRecreates"/>. Host-only: call it once the item's read and write have
    /// both succeeded.</summary>
    public void LandStagedItemState()
    {
        foreach (var (key, value) in StagedItemState)
        {
            PendingState[key] = value;
        }

        StagedItemState.Clear();

        if (StagedItemSessionRecreate is { } recreate)
        {
            _sessionRecreates.Add(recreate);
            StagedItemSessionRecreate = null;
        }

        /* #8146: unqualified on purpose: the labels were checked when they were staged, and the measurement-label sweep
           (CollectorMeasurementSeamTests) reads `.Measure(` call sites as const labels, which these are not. */
        foreach (var staged in StagedItemMeasurements.Entries)
        {
            if (staged.KeepLargest)
            {
                MeasureMax(staged.Label, staged.Value);
            }
            else
            {
                Measure(staged.Label, staged.Value);
            }
        }

        StagedItemMeasurements.Clear();
    }

    /// <summary>Discards everything staged for the current item. Host-only: call it before an item's read,
    /// and whenever the item's read or write did not complete.</summary>
    public void DropStagedItemState()
    {
        StagedItemState.Clear();
        StagedItemMeasurements.Clear();
        StagedItemSessionRecreate = null;
    }

    /// <summary>
    /// The labelled COUNTS this definition measured during the round trip it had already made, rendered onto this run's
    /// <c>collection_log.error_message</c> by the host (#3161). Written through <see cref="Measure"/>. The other context members a
    /// definition writes back are <see cref="PendingState"/>, <see cref="PerItemTextBudgetExceeded"/> and
    /// <see cref="CatchupClampApplied"/>.
    ///
    /// <para><b>Counts, never verdicts</b> (see <see cref="CollectorMeasurement"/>). A stored conclusion is a stale gate the
    /// moment an operator acts on it, the failure <c>CollectorRuntimePrecondition</c> (#2546) exists to prevent. A stored count
    /// stays true and the read derives the verdict fresh.</para>
    /// </summary>
    public IReadOnlyList<CollectorMeasurement> Measurements
    {
        get
        {
            FoldStatementScrub();
            return _measurements;
        }
    }

    private readonly List<CollectorMeasurement> _measurements = new();

    /// <summary>
    /// Records that this definition measured <paramref name="value"/> of <paramref name="label"/>, the only supported way to add to
    /// <see cref="Measurements"/>.
    ///
    /// <para>A repeated label ACCUMULATES, because one context serves the whole cycle: the per-database and per-item loops call
    /// <c>ReadAsync</c>/<c>ReadItemAsync</c> against this same object, and appending would render
    /// <c>events_read=3 events_read=0 events_read=11</c>, which is not a count of anything.</para>
    ///
    /// <para>Throws on a label <see cref="CollectorMeasurementNote.IsValidLabel"/> rejects. Labels are first-party constants, and
    /// <c>CollectorMeasurementSeamTests.EveryMeasurementLabelInTheCollectorsIsLegal</c> walks the source. The renderer counts
    /// rejects instead of throwing, for a list assembled by hand.</para>
    ///
    /// <para>Counts are non-negative by convention: nothing emits a negative, and the health read's detector
    /// (<c>CollectorHealthClassifier.HasMeasurements</c>) does not accept a leading <c>-</c>.</para>
    /// </summary>
    /// <exception cref="ArgumentException">The label is not a legal count name.</exception>
    public void Measure(string label, long value)
    {
        ValidateMeasurementLabel(label);

        for (var i = 0; i < _measurements.Count; i++)
        {
            if (string.Equals(_measurements[i].Label, label, StringComparison.Ordinal))
            {
                _measurements[i] = new CollectorMeasurement(label, _measurements[i].Value + value);
                return;
            }
        }

        _measurements.Add(new CollectorMeasurement(label, value));
    }

    /// <summary>
    /// Records <paramref name="value"/> under <paramref name="label"/>, keeping the LARGER of it and any value already recorded.
    /// For a span or a level rather than a count (#8146: the loss window and the event limit across the databases of one run),
    /// where <see cref="Measure"/>'s sum would report a span nobody waited. Same label rules as <see cref="Measure"/>.
    /// </summary>
    /// <exception cref="ArgumentException">The label is not a legal count name.</exception>
    public void MeasureMax(string label, long value)
    {
        ValidateMeasurementLabel(label);

        for (var i = 0; i < _measurements.Count; i++)
        {
            if (string.Equals(_measurements[i].Label, label, StringComparison.Ordinal))
            {
                _measurements[i] = new CollectorMeasurement(label, Math.Max(_measurements[i].Value, value));
                return;
            }
        }

        _measurements.Add(new CollectorMeasurement(label, value));
    }

    internal static void ValidateMeasurementLabel(string label)
    {
        if (!CollectorMeasurementNote.IsValidLabel(label))
        {
            throw new ArgumentException(
                "Measurement label '" + label + "' is not lowercase snake_case within "
                + CollectorMeasurementNote.MaxLabelLength.ToString(System.Globalization.CultureInfo.InvariantCulture)
                + " characters. Measurements carry counts, so a label must be a count NAME and never "
                + "a sentence - see CollectorMeasurement.",
                nameof(label));
        }

        if (string.Equals(label, CollectorMeasurementNote.RejectedLabelCount, StringComparison.Ordinal))
        {
            throw new ArgumentException(
                "Measurement label '" + label + "' is reserved for the renderer's own count of labels it "
                + "rejected. A note carrying it twice, once as a collector's count and once as that "
                + "counter, is not readable by anything.",
                nameof(label));
        }
    }

    /// <summary>Values the statement filter withheld this cycle because they were named or their match timed out
    /// (#4348).</summary>
    public const string StatementScrubNamedMeasurement = "statement_scrub_named";

    /// <summary>Regex matches that timed out this cycle (#4348).</summary>
    public const string StatementScrubTimeoutsMeasurement = "statement_scrub_timeouts";

    /// <summary>Values withheld unjudged this cycle because the scrub budget was spent. Above 0 means the budget ran
    /// out; in the field it should be 0 (#4348).</summary>
    public const string StatementScrubUnjudgedMeasurement = "statement_scrub_unjudged";

    /// <summary>Milliseconds the statement filter spent this cycle (#4348).</summary>
    public const string StatementScrubMsMeasurement = "statement_scrub_ms";

    private readonly List<ScrubTally> _scrubSessions = new();
    private readonly object _scrubGate = new();

    /// <summary>Test seam (#5459): makes the session <see cref="BeginStatementScrub"/> hands out, so a test can pin a budget that cannot run out on a slow runner or one already spent. Production never sets it.</summary>
    internal Func<SensitiveStatements.Session>? ScrubSessionFactory { get; set; }

    /// <summary>
    /// Starts the statement filter's session for ONE read call (#4348). A collector wraps each statement or plan string with the
    /// session where the string first enters a row, and every string of the call shares the session's 15-second budget. The
    /// context adds each session's counters into the four <c>statement_scrub_*</c> measurements, written only when the cycle
    /// judged a value.
    /// </summary>
    public SensitiveStatements.Session BeginStatementScrub()
    {
        var session = ScrubSessionFactory?.Invoke() ?? new SensitiveStatements.Session();
        lock (_scrubGate)
        {
            _scrubSessions.Add(new ScrubTally(session));
        }

        return session;
    }

    /// <summary>One session and what has already been added to the measurements for it, so a second read of
    /// <see cref="Measurements"/> adds only what the session did since.</summary>
    private sealed class ScrubTally(SensitiveStatements.Session session)
    {
        public SensitiveStatements.Session Session { get; } = session;
        public long Named { get; set; }
        public long TimedOut { get; set; }
        public long Unjudged { get; set; }
        public long Ms { get; set; }
    }

    private bool _scrubMeasured;

    private void FoldStatementScrub()
    {
        lock (_scrubGate)
        {
            if (_scrubSessions.Count == 0)
            {
                return;
            }

            long named = 0, timedOut = 0, unjudged = 0, ms = 0;
            var judged = false;
            foreach (var tally in _scrubSessions)
            {
                var s = tally.Session;
                judged |= s.Values > 0;
                named += s.Named - tally.Named;
                timedOut += s.TimedOut - tally.TimedOut;
                unjudged += s.Unjudged - tally.Unjudged;
                ms += s.ElapsedMs - tally.Ms;
                tally.Named = s.Named;
                tally.TimedOut = s.TimedOut;
                tally.Unjudged = s.Unjudged;
                tally.Ms = s.ElapsedMs;
            }

            if (!judged && !_scrubMeasured)
            {
                return;
            }

            _scrubMeasured = true;
            this.Measure(StatementScrubNamedMeasurement, named);
            this.Measure(StatementScrubTimeoutsMeasurement, timedOut);
            this.Measure(StatementScrubUnjudgedMeasurement, unjudged);
            this.Measure(StatementScrubMsMeasurement, ms);
        }
    }

    /// <summary>Wait types excluded from collection (Lite: ignored_wait_types.json — #1240).</summary>
    public IReadOnlySet<string> IgnoredWaitTypes { get; init; } = s_emptySet;

    /// <summary>Per-server excluded database names (spliced via <see cref="DatabaseExclusionFilter"/>).</summary>
    public IReadOnlyList<string> ExcludedDatabases { get; init; } = System.Array.Empty<string>();

    /// <summary>
    /// The per-collector database ALLOW-LIST (#3477), resolved by the host through the schedule row's layering (per-server over
    /// fleet-wide over unscoped). Empty means UNSCOPED: every database the server enumerates. Non-empty means only the named
    /// databases, spliced into the enumerations <see cref="ExcludedDatabases"/> rides via <see cref="DatabaseScopeFilter"/>, so
    /// the exclusion still wins. Lite never sets it, because its schedule store has no scope column.
    /// </summary>
    public IReadOnlyList<string> DatabaseScope { get; init; } = System.Array.Empty<string>();

    /// <summary>
    /// When true, the query_stats and query_store collectors capture the execution plan text into their plan column
    /// (query_stats.query_plan_xml / query_store_stats.query_plan_text). When false they leave it NULL and the SQL is the no-plan
    /// form. Lite never sets it, because plans blew out DuckDB and parquet. Darling sets it, because PostgreSQL TOAST compresses
    /// the plan text. It matches the full Dashboard's per-collector <c>config.collection_schedule.collect_plan</c> flag
    /// (install/08_collect_query_stats.sql, install/09_collect_query_store.sql).
    /// </summary>
    public bool CapturePlanXml { get; init; }

    /// <summary>
    /// #5158: when true (and <see cref="CapturePlanXml"/> is on), <c>query_stats</c> leaves the plan out of its main query, so the
    /// SELECT is the no-plan form Lite ships and ordinals 44/45 do not exist. <c>procedure_stats</c> does the same at module grain
    /// (its plan ordinals are 27/28) and adds three identity columns at 27-29 in their place, and its fetch is
    /// <c>ProcedureStatsCollector.BuildPlanFetchQuery</c>. The host then fetches plan XML in a second target query,
    /// <c>QueryStatsCollector.BuildPlanFetchQuery</c>, for only the plans it has not committed. Inline capture renders and ships
    /// about 200 plans every run whether or not the store holds them.
    /// </summary>
    public bool DeferPlanXmlFetch { get; init; }

    /// <summary>
    /// #7419: when true, <c>query_stats</c> returns NULL for <c>query_text</c> in its main query, and the host reads the text of
    /// the kept rows it holds no digest for in a second target query, <c>QueryStatsCollector.BuildTextFetchQuery</c>. The main
    /// query still applies <c>sys.dm_exec_sql_text</c>, because the own-statement filter and the host object name read it, so
    /// what the host saves is the <c>SUBSTRING</c> and the transfer of text for rows the store already knows. A host that sets it
    /// must set <c>Row.QueryText</c> or <c>Row.KnownTextDigest</c> on every row it wants stored with a text. Lite stores the text
    /// on every row and leaves it false.
    /// </summary>
    public bool DeferTextFetch { get; init; }

    /// <summary>
    /// #9533: the read watermark <c>QueryStatsCollector.BuildQuery</c> took for this run (null when it took none), left for the same
    /// run's read to judge against the server's own clock and to refresh. Set by the definition, once per query it builds.
    /// </summary>
    internal ReadWatermark? ReadWatermarkTaken { get; set; }

    /// <summary>
    /// #5158: appends the plan-identity columns (<c>plan_statement_count</c>, <c>plan_last_statement_compile</c>,
    /// <c>plan_generation_sum</c>) to <c>procedure_stats</c>, so a host can recognize plans it holds.
    /// They follow the inline plan columns (ordinals 29-31) when <see cref="CapturePlanXml"/> is on and
    /// <see cref="DeferPlanXmlFetch"/> is off, else sit at ordinals 27-29. Default false leaves every collector's SQL unchanged.
    /// </summary>
    public bool PlanIdentityColumns { get; init; }

    /// <summary>
    /// Whether this target has granted <c>pg_read_binary_file</c> (#4046), resolved by the host through
    /// <see cref="PgReadBinaryFileCapability.IsGrantedAsync"/> before <c>BuildQuery</c> runs. True switches the log tail
    /// from <see cref="PgServerLogTail.TailCteSql"/> to <see cref="PgServerLogTail.TailCteBinarySql"/>.
    /// </summary>
    public bool PgReadBinaryFileGranted { get; set; }

    /// <summary>
    /// Whether the login can execute <c>pg_current_logfile(text)</c> (#12102), resolved by the host through
    /// <see cref="PgCurrentLogFileCapability.IsGrantedAsync"/> before <c>BuildQuery</c> runs. False sends the tail
    /// without the call and picks the file by modification time, because a login without the grant fails the
    /// whole statement with 42501.
    /// </summary>
    public bool PgCurrentLogFileGranted { get; set; }

    /// <summary>
    /// Whether the login can execute <c>pg_control_checkpoint()</c> (#12106), resolved by the host through
    /// <see cref="PgControlCheckpointCapability.IsGrantedAsync"/> before <c>BuildQuery</c> runs. False sends the
    /// write-stats timeline column as NULL, because a login without the grant fails the whole statement with 42501.
    /// </summary>
    public bool PgControlCheckpointGranted { get; set; }

    /// <summary>
    /// Bytes the text log tails move their read start forward (#4735), 0 for an ordinary read. PostgreSQL refuses a
    /// <c>pg_read_file</c> slice that starts inside a multi-byte character (22021), so the host retries with 1, 2, then 3.
    /// <see cref="PgServerLogTail.WithResume"/> binds it.
    /// </summary>
    public int PgLogReadShiftBytes { get; set; }

    /// <summary>
    /// Whether <c>log_destination</c> includes <c>csvlog</c> (#4053), resolved by the host through
    /// <see cref="PgLogFormatCapability.IsCsvlogEnabledAsync"/> before <c>BuildQuery</c> runs. Only <c>pg_log_events</c> reads it.
    /// True switches it to the csvlog pair built on <see cref="PgServerLogTail.TailCsvCteSql"/>.
    /// </summary>
    public bool PgLogUsesCsvlog { get; set; }

    /// <summary>
    /// Whether <c>log_destination</c> includes <c>jsonlog</c> (#4053), resolved by the host through
    /// <see cref="PgLogFormatCapability.IsJsonlogEnabledAsync"/> before <c>BuildQuery</c> runs. Only <c>pg_log_events</c> reads it.
    /// True switches it to the jsonlog pair built on <see cref="PgServerLogTail.TailJsonCteSql"/> and
    /// <see cref="PgServerLogTail.TailJsonCteBinarySql"/>. It wins over csvlog when both are configured
    /// (see <see cref="PgLogFormatCapability"/>).
    /// </summary>
    public bool PgLogUsesJsonlog { get; set; }

    /// <summary>
    /// The target's server-wide <c>log_error_verbosity</c> (#12075), resolved by the host through
    /// <see cref="PgLogFormatCapability.ErrorVerbosityAsync"/> before <c>BuildQuery</c> runs, for <c>pg_log_events</c> only.
    /// The stderr reader strips a SQLSTATE front only when it is <see cref="PgLogErrorVerbosity.Verbose"/>, or
    /// <see cref="PgLogErrorVerbosity.Unknown"/> and the entry carries a <c>LOCATION:</c> line.
    /// </summary>
    public PgLogErrorVerbosity PgLogErrorVerbosity { get; set; }

    /// <summary>
    /// The login the service connects to this PostgreSQL target as (#12086). <c>pg_log_events</c> leaves out of the
    /// slow-statement family the wait sampler's own sleep statements that run under it
    /// (<see cref="PgSlowStatementEventParser.IsSamplerSleep"/>). Null judges only lines that name no user, by statement text.
    /// </summary>
    public string? PgMonitoringLogin { get; set; }

    /// <summary>
    /// Set by the stderr reader (#12078) when the entries it read are in the other format than
    /// <see cref="PgLogErrorVerbosity"/> names (<see cref="PgLogEntryAssembler.SawTheOtherFormat"/>), so the host
    /// asks the target again, at most once in the cache's lifetime. The cached setting still decides how that read parses.
    /// </summary>
    public bool PgLogErrorVerbosityReread { get; set; }

    /// <summary>
    /// The <see cref="Encoding"/> that decodes the binary route's bytes (#4062): the database's <c>server_encoding</c>,
    /// mapped by <see cref="PgServerEncoding.TryGet"/>. Null whenever <see cref="PgReadBinaryFileGranted"/> is false, so a
    /// caller that reads the bytea as text without checking the grant fails loudly instead of defaulting to UTF-8.
    /// </summary>
    public Encoding? PgLogEncoding { get; set; }

    /// <summary>
    /// Asks the target to prove the time of log lines stamped in a NAMED local zone (#6866). The host sets it on a
    /// connection of its own, since the log read holds the main one open while it parses. Null refuses a target
    /// whose <c>log_timezone</c> is not UTC. See <see cref="PgLogNamedZone"/>.
    /// </summary>
    public PgLogZoneResolver? PgLogZoneResolver { get; set; }

    /// <summary>
    /// Whether this target has granted read access to <c>pg_file_settings</c> (#4251), resolved by the host through
    /// <see cref="PgFileSettingsCapability.IsReadableAsync"/> before <c>BuildQuery</c> runs, for
    /// <see cref="PgServerConfigCollector"/> alone. <c>pending_restart</c> from <c>pg_settings</c> reads false on a
    /// connection opened after a reload because that column is backend-local. True folds in <c>pg_file_settings</c>, which has no such blind spot.
    /// </summary>
    public bool PgFileSettingsReadable { get; set; }

    /// <summary>
    /// The store's log-hash key (#4004), which keys the <c>pg_log_events</c> identities <c>raw_line_hash</c> and
    /// <c>statement_fingerprint</c>. The host loads it once at start from outside the store. Null (Lite never collects
    /// PostgreSQL logs, or the key file could not be used) makes the collector refuse to run before it touches the target.
    /// </summary>
    public PgLogHashKey? LogHashKey { get; init; }

    /// <summary>
    /// When true, the query_store payload leaves <c>query_sql_text</c> NULL and the host resolves statement text through
    /// <see cref="QueryStoreCollector.BuildTextFetchByIdsQuery"/> (#2150).
    /// A Top-N Sort carries every output column through the sort and reads all its input first, so selecting the
    /// <c>nvarchar(max)</c> text inside <c>TOP ... WITH TIES</c> materializes it for the whole qualifying set. See #2150 for the measurement.
    /// Lite keeps the text inline in DuckDB, so the flag is gated and the column keeps its ordinal either way.
    /// </summary>
    public bool FetchQueryTextSeparately { get; init; }

    /// <summary>
    /// Whether this cycle's query_store payload includes the OPEN Query Store interval (#2312). When false, the interval
    /// pre-filter adds <c>i.end_time &lt;= SYSUTCDATETIME()</c>: closed intervals are immutable, while re-reading the
    /// open interval's cumulative snapshot is the whole re-read bill on a big primary. Set PER ITEM by the hosts'
    /// watermark delegates from <see cref="QueryStoreOpenIntervalState.ShouldIncludeOpenInterval"/>, like
    /// <see cref="Watermark"/>, so it is mutable.
    /// </summary>
    public bool IncludeOpenInterval { get; set; } = true;

    /// <summary>
    /// Whether the server's <c>query_store_replica</c> setting is set (#6254). The query_store enumeration reads
    /// each database's flush interval only then; with it false the enumeration is today's. Set once per run by the host, before <see cref="QueryStoreCollector.BuildEnumerationQuery"/>.
    /// </summary>
    public bool QueryStoreReplicaConfigured { get; set; }

    /// <summary>
    /// Which connection this item's query_store read goes to (#6254): the primary or the readable replica. Set PER ITEM
    /// from <see cref="QueryStoreReplicaRouting.Decide"/>, like <see cref="Watermark"/>.
    /// </summary>
    public QueryStoreReadSource QueryStoreReadSource { get; set; } = QueryStoreReadSource.Primary;

    /// <summary>
    /// The look-back this item's cutoff already includes (#6254, #6279), zero when the cutoff is unchanged. Set per item
    /// from <see cref="QueryStoreRouteDecision.LookBack"/>. A nonzero value sends the rows through <see cref="QueryStoreShipGuard"/>.
    /// </summary>
    public TimeSpan QueryStoreLookBack { get; set; }

    /// <summary>
    /// Whether this item's read may stage the <c>qsowm:</c> open-interval stamp (#2312). False for a replica read
    /// (<see cref="QueryStoreRouteDecision.StageOpenIntervalStamp"/>), which always includes the open interval and must
    /// not start the primary's 30-minute throttle (#6254).
    /// </summary>
    public bool StageQueryStoreOpenIntervalStamp { get; set; } = true;

    /// <summary>
    /// When true, the default_trace_events collector records Object:Created/Altered/Deleted schema-change (DDL) events.
    /// When false its <c>@include_object_ddl</c> gate drops that slice and keeps the other curated categories. Darling
    /// sets it from darling.json's <c>collectSchemaChangeEvents</c> to silence create/drop-heavy workloads. Lite never sets it.
    /// </summary>
    public bool CollectSchemaChangeEvents { get; init; } = true;

    /// <summary>
    /// Host-configured perfmon counter override (Lite: perfmon_counters.json). Null means the
    /// definition's curated default list applies.
    /// </summary>
    public IReadOnlyList<string>? PerfmonCounterOverride { get; init; }

    /// <summary>
    /// The name of this install's long-query completions session (#4961), made by the host from its product and install id
    /// (<see cref="LongQueryCompletionsCollector.XeSessionNameFor"/>). Null when the host has no install id: the host
    /// reports a fault before the read, so the definition never falls back to another install's name.
    /// </summary>
    public string? LongQuerySessionName { get; init; }

    /// <summary>
    /// The session the deadlock or blocked-process read names in the database being read (#4961): the shared name, or this
    /// install's own when the host's ensure fell back to it there. Set per database beside <see cref="CurrentDatabaseName"/>.
    /// Null reads the shared name. The definitions refuse any name that is neither the shared name nor an own name of their capture.
    /// </summary>
    public string? AlwaysOnSessionName { get; set; }

    /// <summary>
    /// Host override for the per-item text byte budget (#2164), in bytes. Null keeps the definition's
    /// <see cref="ICollectorDefinition{TRow}.PerItemTextByteBudget"/>, which is what Lite passes. Darling supplies it from the
    /// store's operator knob. The compile-time 64 MB is a minute of ASYNC_NETWORK_IO on a cross-region link, and a smaller
    /// budget costs catch-up latency, never data, because boundary-group completion (#1960) keeps every cut resumable.
    /// Peak transient memory is about (concurrent sweeps) x (this budget), so the UI hints name the sweep width too (#2170).
    /// </summary>
    public int? TextByteBudgetOverride { get; init; }

    /// <summary>
    /// Result of the definition's enumeration probe (<c>ICollectorDefinition.BuildEnumerationProbe</c>), set by the host
    /// between enumeration and the per-item loop. Null when the definition declares no probe, the probe failed, or it
    /// returned SQL NULL, and the definition then uses its documented default (query_store: PRODUCTVERSION 13).
    /// The host also mutates <see cref="Watermark"/> and <see cref="CurrentDatabaseName"/> mid-cycle.
    /// </summary>
    public object? EnumerationProbeResult { get; set; }

    /// <summary>
    /// Set by a definition's read method when it stops reading a database's rows because its
    /// <see cref="ICollectorDefinition{TRow}.PerItemTextByteBudget"/> was reached (#1556), and read back by the host to
    /// surface the collection WARNING. Each budgeted definition resets it at the top of its read, so the host reads it
    /// right after the read returns: from <c>ReadItemAsync</c> on the enumerated path, <c>ReadAsync</c> on the Azure per-database path (#1836).
    /// </summary>
    public bool PerItemTextBudgetExceeded { get; set; }

    /// <summary>
    /// <c>Proc [Database Id = N Object Id = M]</c> pairs this cycle's events need resolved (#3307), filled by a definition's
    /// read method and read back by its <see cref="ICollectorDefinition{TRow}.BuildSupplementalQuery"/> on the same object,
    /// so one batched lookup serves every event. Only <c>deadlocks</c> and <c>blocked_process_report</c> fill it. An empty
    /// list makes <c>BuildSupplementalQuery</c> return null. The Azure SQL DB per-database path fills it and never drains it,
    /// so those rows keep the raw placeholder, since <c>OBJECT_NAME</c> cannot read another database's metadata there anyway.
    /// </summary>
    public List<ProcPlaceholderId> ProcPlaceholderIds { get; } = new();

    /// <summary>
    /// #8865: the error log read <c>database_protection</c> decided on, set by its <c>ReadAsync</c> and drained by its
    /// <c>BuildSupplementalQuery</c>. Null when there is nothing to read: a platform-managed target (Azure SQL Database,
    /// Managed Instance) or a pass that listed no databases. Like <see cref="ProcPlaceholderIds"/>, the Azure SQL DB
    /// per-database loops never set it.
    /// </summary>
    public DatabaseProtectionErrorLogState.ErrorLogPlan? DatabaseProtectionErrorLogPlan { get; set; }

    /// <summary>
    /// #9529: the host's store of estimated plans <c>query_snapshots</c> fetched recently, so a still-running statement is
    /// not asked for the same plan every minute. Null (also what the on-demand live reads leave) reuses nothing: every plan
    /// is fetched under the per-run cap and the SQL binds no plan-key parameters.
    /// </summary>
    public QuerySnapshotPlanCache? SnapshotPlanCache { get; init; }

    /// <summary>
    /// #9529: the plans <c>query_snapshots</c> named as already held when it built this run's query, keyed by plan key.
    /// <c>ReadAsync</c> fills skipped rows from exactly this set, whatever another run does to the cache in between.
    /// Null when no cache was supplied.
    /// </summary>
    public IReadOnlyDictionary<string, string>? SnapshotKnownPlans { get; set; }

    /// <summary>
    /// Milliseconds <c>ExecuteReaderAsync</c> took to return for the item just read (#2164), set by the host around the open.
    /// For a multi-statement batch such as query_store's staged shape, ADO.NET returns the reader at the first ROWSET, so
    /// this spans every preceding non-rowset statement plus the final select's time-to-first-row. The rest is drain, which the
    /// byte budget and read loop govern. Zero when the host does not measure it (Lite), so never read zero as "instant".
    /// </summary>
    public long PerItemOpenMs { get; set; }

    /// <summary>
    /// True once the host has measured this item's phases (#2854), the enumerated twin of the server-scoped
    /// <c>ServerPhasesMeasured</c> flag. Set from the same <c>finally</c> that stamps <see cref="PerItemOpenMs"/>, so a
    /// faulting open still declares itself measured. <c>PerItemOpenMs &gt; 0</c> cannot tell an instant open from one that
    /// never ran. A host that measures nothing leaves this false and prints nothing.
    /// </summary>
    public bool PerItemPhasesMeasured { get; set; }

    /// <summary>
    /// Milliseconds the SERVER-SCOPED read's <c>ExecuteReaderAsync</c> took (#2851), the twin of
    /// <see cref="PerItemOpenMs"/> for the path that collects a whole server in one query. It is a separate field because
    /// the enumerated log site gates on <c>PerItemOpenMs &gt; 0</c>, and sharing it would make a server-scoped run print a
    /// per-database line with no database name. Zero when unmeasured, so never read zero as "instant"
    /// (the ServerPhasesMeasured flag gates the log line).
    /// </summary>
    public long ServerScopeOpenMs { get; set; }

    /// <summary>
    /// Milliseconds the server-scoped <c>ReadAsync</c> took (#2851), row streaming. It has its own stopwatch instead of being
    /// the residual because on the enumerated path drain IS the residual (see <see cref="DrainMsFrom"/>) and absorbs query
    /// building, command construction and the supplemental query. Here those are separated, so a large residual is a finding.
    /// </summary>
    public long ServerScopeDrainMs { get; set; }

    /// <summary>
    /// Rows the server-scoped drain delivered (#2864), counted by <see cref="DrainCountingDataReader"/> rather than by the
    /// collector's loop. It differs from the stored row count: an abandoned cycle ships nothing, so <c>rows_collected</c> is 0
    /// whether the target sent no rows or sent 149 and went quiet. -1 means the host did not wrap the reader.
    /// </summary>
    public long ServerScopeRowsRead { get; set; } = -1;

    /// <summary>
    /// UTF-16 payload bytes the server-scoped drain delivered (#2864): the string and binary getters only, not the wire size,
    /// which no <c>DbDataReader</c> exposes. The target collectors are dominated by one large text column. -1 when unmeasured.
    /// </summary>
    public long ServerScopeBytesRead { get; set; } = -1;

    /// <summary>
    /// The drain stopwatch's reading at the LAST successful read (#2864). Subtracting it from
    /// <see cref="ServerScopeDrainMs"/> gives how long the reader sat with nothing arriving, which separates a slow stream
    /// from a stalled one. -1 when no row arrived or when unmeasured (the row count tells them apart), and 0 stays free
    /// because "row 1 arrived instantly" is a real answer.
    /// </summary>
    public long ServerScopeLastReadMs { get; set; } = -1;

    /// <summary>
    /// The monitored target's own session identifier for this run (#2864): SQL Server's SPID, PostgreSQL's backend pid.
    /// Null when the provider does not expose one. Read from the open connection as a property, not by <c>SELECT @@SPID</c>,
    /// which would cost a round trip per collector per server per cycle. It joins a stalled run to <c>waiting_tasks</c>,
    /// <c>dmv_blocking_snapshot</c> and <c>query_snapshots</c>.
    /// </summary>
    public int? TargetSessionId { get; set; }

    /* #2855: the AZURE PER-DATABASE split — a THIRD decomposition, not a rename of either one above, and the
       prefix is the whole reason it is separate. This branch opens a connection PER DATABASE, which neither
       other path does: the enumerated path reuses one target connection across every item, and the
       server-scoped path opens one for the whole server. So `connect:` is a phase here and nowhere else, and
       on Azure SQL DB it is a real recurring cost — a fresh login per database, per cycle.

       Why not reuse PerItem*: the enumerated log site gates on PerItemPhasesMeasured and prints an item
       name it takes from the enumeration, so sharing those fields would make an Azure run print as an
       enumerated one. That is exactly the collision ServerScopeOpenMs's own comment records as the reason
       the server-scoped path got its own prefix instead of reusing PerItemOpenMs; this follows that
       precedent rather than re-litigating it.

       NOT persisted, deliberately. The server-scoped split is 1:1 with a collection_log row, so V108 could
       store it in columns; this one is N:1 — many databases per run — and how to shape that is an open
       decision tracked as #2860. This is emit-and-log only, and the schema is untouched at V109. */

    /// <summary>
    /// Milliseconds <c>OpenDatabaseConnectionAsync</c> took for the database just read (#2855), a phase only this path has.
    /// It is separate from the open because a slow connect is login, TLS and Azure gateway redirect, which pooling addresses,
    /// while a slow <see cref="PerDatabaseOpenMs"/> is server-side work before the first row. Zero when unmeasured, so
    /// never read zero as "instant" (see <see cref="PerDatabasePhasesMeasured"/>).
    /// </summary>
    public long PerDatabaseConnectMs { get; set; }

    /// <summary>
    /// Milliseconds the per-database <c>ExecuteReaderAsync</c> took (#2855), the same contract as
    /// <see cref="PerItemOpenMs"/> and <see cref="ServerScopeOpenMs"/>: the reader returns at the first rowset, so this spans
    /// every preceding non-rowset statement plus time-to-first-row, which no client-side byte budget can shorten.
    /// </summary>
    public long PerDatabaseOpenMs { get; set; }

    /// <summary>
    /// Milliseconds the per-database <c>ReadAsync</c> took (#2855), row streaming. It has its own stopwatch instead of being
    /// the residual (the <see cref="ServerScopeDrainMs"/> discipline), which would absorb query building, command
    /// construction and the trailing probe-failure rowset.
    /// </summary>
    public long PerDatabaseDrainMs { get; set; }

    /// <summary>
    /// True once the host has measured this database's phases (#2855), the per-database twin of
    /// <see cref="PerItemPhasesMeasured"/> and <c>ServerPhasesMeasured</c>. Set from the same <c>finally</c> that stamps
    /// <see cref="PerDatabaseConnectMs"/>, so a faulting connect still reports what it burned. A flag rather than
    /// <c>SomeMs &gt; 0</c> because an instant phase and an unmeasured one both read zero (#2854).
    /// </summary>
    public bool PerDatabasePhasesMeasured { get; set; }

    /// <summary>
    /// The part of the database's blended <c>sql:</c> total that is none of the three phases: command construction, the
    /// trailing probe-failure rowset the payload contract may carry, and teardown of the reader, command and connection
    /// (one close per database). The watermark read and <c>BuildQuery</c> run before the stopwatch starts, so they are
    /// outside it. Defined here so a test pins the shipped arithmetic (the <see cref="DrainMsFrom"/> discipline).
    /// Clamped at zero because three stopwatches can overshoot the parent by a millisecond or two.
    /// </summary>
    public long PerDatabaseOtherMsFrom(long databaseSqlMs) =>
        Math.Max(0, databaseSqlMs - PerDatabaseConnectMs - PerDatabaseOpenMs - PerDatabaseDrainMs);

    /// <summary>
    /// The database's split as one value, or NULL when the host did not measure it (#2855), so "no split" and "no line" are
    /// one decision. It gates on <see cref="PerDatabasePhasesMeasured"/>, never on a non-zero figure, and returns one value
    /// so a caller cannot print a decomposition that does not add up. The parent is a parameter so no stored copy can drift.
    /// </summary>
    public PerDatabasePhaseSplit? PerDatabasePhasesFrom(long databaseSqlMs) =>
        PerDatabasePhasesMeasured
            ? new PerDatabasePhaseSplit(
                PerDatabaseConnectMs, PerDatabaseOpenMs, PerDatabaseDrainMs, PerDatabaseOtherMsFrom(databaseSqlMs))
            : null;

    /// <summary>
    /// Milliseconds the item's watermark refresh took (#2164), set by the host when it runs one. For query_store it is a
    /// STORE read (and on the catch-up path a write), yet the driver's <c>sql:</c> stopwatch starts before it, so it is
    /// subtracted rather than inflating drain. Zero when the host runs no per-item watermark.
    /// </summary>
    public long PerItemWatermarkMs { get; set; }

    /// <summary>
    /// Milliseconds the item's separate plan-XML fetch took (#2312), set by the host that runs one (Darling, since Lite has
    /// none). The fetch sits inside the driver's per-item <c>sql:</c> stopwatch but is neither open nor drain: it is its own
    /// query against <c>sys.query_store_plan</c> and can dominate the item on a database with a huge Query Store catalog.
    /// Measured so drain does not absorb it, as in #2164.
    /// </summary>
    public long PerItemPlanFetchMs { get; set; }

    /// <summary>
    /// #5158: how many statement plans the host rendered on the monitored server this pass, with
    /// <see cref="DeferPlanXmlFetch"/> on. A row whose plan the host already held is not counted. Zero when the
    /// fetch is not deferred.
    /// </summary>
    public int PerItemPlanRenderedRows { get; set; }

    /// <summary>#5158: the measured plan size, in bytes, of the plans counted by <see cref="PerItemPlanRenderedRows"/>, over-cap plans included.</summary>
    public long PerItemPlanRenderedBytes { get; set; }

    /// <summary>
    /// Milliseconds the item's separate statement-text fetch took (#2150, #2312), the same contract as
    /// <see cref="PerItemPlanFetchMs"/>: inside <c>sql:</c>, not drain, zero when the host runs no separate fetch.
    /// </summary>
    public long PerItemTextFetchMs { get; set; }

    /* #2811: the fetch phases above are each a whole METHOD, not a query. FetchAndStorePlansAsync
       round-trips the store to learn what is already held, issues at most two target statements, and writes
       the results back — two of those three steps are Postgres. A 189,562ms plan_fetch on a production
       database was read as SQL Server query time for a full day and tuned on that premise; the tuning was
       measured at 0.508s in isolation and moved production nothing, because nobody could see which step held
       the time. These sub-phases exist so that question is answered by the log rather than by argument. Same
       zero-means-unmeasured contract as their parent.

       #2819 removed a fourth step this comment used to open with. The method acquired its own store
       connection, and that acquisition — not the query — was the phase: the probe SQL measured 0.39ms while
       the phase measured 673-6,663ms, and a zero-id cycle issuing no SQL at all still cost 673ms. Both
       fetches now borrow the connection the collector body already holds, so no acquisition happens here and
       probe: below is the round trip alone. Kept in the record rather than edited away, because the reason
       these fields exist is that a phase whose documentation outlived what it measures is how the cost was
       misread in the first place. */

    /// <summary>
    /// Milliseconds of <see cref="PerItemPlanFetchMs"/> spent on the touch/probe round trip that decides which plans are
    /// still owed, the STORE half that runs before any target query. The fetch borrows the collector body's connection
    /// (#2819), so this is the round trip only and carries no pool wait.
    /// </summary>
    public long PerItemPlanProbeMs { get; set; }

    /// <summary>
    /// Milliseconds of <see cref="PerItemPlanFetchMs"/> spent in the TARGET statements only, summed across chunks:
    /// <c>ExecuteReaderAsync</c> plus the row-read loop against <c>sys.query_store_plan</c>. Only this one is comparable
    /// to a benchmark of the statement.
    /// </summary>
    public long PerItemPlanTargetMs { get; set; }

    /// <summary>
    /// Milliseconds of <see cref="PerItemPlanFetchMs"/> spent writing the fetched plans back to the store.
    /// </summary>
    public long PerItemPlanWriteMs { get; set; }

    /// <summary>Target statements issued for the plan fetch (chunk count) — 0, 1 or 2 at today's cap.</summary>
    public int PerItemPlanChunks { get; set; }

    /// <summary>
    /// Plan ids the fetch attempted this pass. With <see cref="PerItemPlanTargetMs"/> it gives a per-id cost, which is how to
    /// compare a cold pass against a benchmark over hot plans, since the totals alone hide the difference.
    /// </summary>
    public int PerItemPlanIdsAttempted { get; set; }

    /// <summary>
    /// #11334: the plans that qualify for a Query Store plan fetch (carried ranked debt plus queued persistent plans) and were not fetched this pass.
    /// Null until a fetch pass reports it, so a pass that never got that far (a throw, a store that is down) reads as unknown and not as zero.
    /// </summary>
    public int? PerItemPlanFetchPending { get; set; }

    /// <summary>#11334: the age in seconds of the oldest pending plan, from first seen. Zero when nothing is pending. Null when <see cref="PerItemPlanFetchPending"/> is.</summary>
    public int? PerItemPlanFetchOldestSeconds { get; set; }

    /// <summary>#11334: the unranked, unmapped plans tracked this pass that do not yet qualify for a fetch. Null when <see cref="PerItemPlanFetchPending"/> is.</summary>
    public int? PerItemPlanFetchLeftOut { get; set; }

    /// <summary>
    /// Plan references handed to the touch/probe round trip this pass, the input size <see cref="PerItemPlanProbeMs"/> scales
    /// with. It is separate from <see cref="PerItemPlanIdsAttempted"/>, which counts only the ids that came back MISSING and
    /// were fetched from the target, so a pass that probes many references and finds nothing owed logs zero attempted ids.
    /// Dividing probe cost by the attempted count drew a phantom gap (#2823), so this is the denominator.
    /// </summary>
    public int PerItemPlanProbeIds { get; set; }

    /// <summary>Store-half of <see cref="PerItemTextFetchMs"/> — the touch/probe round trip. Same contract as
    /// <see cref="PerItemPlanProbeMs"/>, including borrowing the body's connection rather than opening one (#2819).</summary>
    public long PerItemTextProbeMs { get; set; }

    /// <summary>Target-half of <see cref="PerItemTextFetchMs"/>. Same contract as <see cref="PerItemPlanTargetMs"/>.</summary>
    public long PerItemTextTargetMs { get; set; }

    /// <summary>Store-write half of <see cref="PerItemTextFetchMs"/>. Same contract as <see cref="PerItemPlanWriteMs"/>.</summary>
    public long PerItemTextWriteMs { get; set; }

    /// <summary>Target statements issued for the text fetch (chunk count).</summary>
    public int PerItemTextChunks { get; set; }

    /// <summary>Query ids the text fetch attempted this pass. Same purpose as <see cref="PerItemPlanIdsAttempted"/>.</summary>
    public int PerItemTextIdsAttempted { get; set; }

    /// <summary>Query references handed to the text touch/probe round trip. Same purpose and same reason
    /// for existing separately as <see cref="PerItemPlanProbeIds"/>.</summary>
    public int PerItemTextProbeIds { get; set; }

    /// <summary>
    /// The part of <see cref="PerItemPlanFetchMs"/> that is neither probe, target, nor write: the method's own bookkeeping
    /// (candidate capping, the size estimator, the carry-over set maths). It makes the sub-split SUM to its parent by
    /// construction, and a large value is a finding in our own code. Clamped at zero for the stopwatch-skew reason of
    /// <see cref="DrainMsFrom"/>.
    /// </summary>
    public long PlanFetchOtherMs =>
        Math.Max(0, PerItemPlanFetchMs - PerItemPlanProbeMs - PerItemPlanTargetMs - PerItemPlanWriteMs);

    /// <summary>Text-fetch twin of <see cref="PlanFetchOtherMs"/>.</summary>
    public long TextFetchOtherMs =>
        Math.Max(0, PerItemTextFetchMs - PerItemTextProbeMs - PerItemTextTargetMs - PerItemTextWriteMs);

    /// <summary>
    /// The item's row-STREAMING time: the driver's blended per-item total minus the non-streaming phases
    /// (<see cref="PerItemWatermarkMs"/>, <see cref="PerItemOpenMs"/>, <see cref="PerItemPlanFetchMs"/>,
    /// <see cref="PerItemTextFetchMs"/>). Defined here so a test pins the shipped arithmetic. Clamped at zero because
    /// the phases use separate stopwatches.
    /// </summary>
    public long DrainMsFrom(long itemSqlMs) =>
        Math.Max(0, itemSqlMs - PerItemOpenMs - PerItemWatermarkMs - PerItemPlanFetchMs - PerItemTextFetchMs);

    /// <summary>
    /// Cumulative text bytes the budgeted read materialized for the item just read (#1960), reset and written beside
    /// <see cref="PerItemTextBudgetExceeded"/>. The host reads it for the bounded-cycle WARNING, so a long catch-up reports
    /// how much each cycle shipped.
    /// </summary>
    public long PerItemTextBytesShipped { get; set; }

    /// <summary>
    /// The watermark-column value of the LAST row the budgeted read kept for the item just read (#1960): under oldest-first
    /// shipping, the boundary the next cycle resumes from. Reset and written beside <see cref="PerItemTextBudgetExceeded"/>.
    /// Null when the read kept no rows or the boundary row had no watermark value. Read for the bounded-cycle WARNING.
    /// </summary>
    public DateTime? PerItemShippedBoundary { get; set; }

    /// <summary>
    /// #9359: a write the Darling store runs on the batch's own connection and transaction, after the rows and every side
    /// write and just before the commit, so a slice's state commits with its rows and a fault rolls the rows back. Set by
    /// the Query Store backfill, null elsewhere. Typed on the provider-neutral base classes so this project does not
    /// reference the store driver.
    /// </summary>
    public Func<DbConnection, DbTransaction, System.Threading.CancellationToken, System.Threading.Tasks.Task>? StoreTransactionWrite { get; set; }

    /// <summary>
    /// Catch-up signal (#1836): set by a definition whose cutoff computation floored a stale watermark to the
    /// <see cref="WatermarkPolicy"/> horizon, so the host can log the bounded history hole the clamp creates. Only
    /// query_store clamps, and only the Azure per-database branch needs it, because on the enumeration path the HOST clamps
    /// and logs first, so this stays false and the warning is not duplicated. Written per database at query build time.
    /// </summary>
    public bool CatchupClampApplied { get; set; }

    /// <summary>
    /// How many of this cycle's store writes stored their rows only on a second attempt (#3099). Set by the host, never by a
    /// definition. A count rather than a flag because the fan-out paths write once per database or enumerated item, and one
    /// retried batch of thirty differs from every batch retried. Zero means no write needed a second attempt. It is read once
    /// per cycle to compose the collection_log note, because a write that fails and then succeeds otherwise leaves a plain
    /// SUCCESS row.
    /// </summary>
    public int StoreWriteReattempts { get; set; }

    /// <summary>
    /// How many of this cycle's Query Store batches stored their raw rows but missed Darling's latest-snapshot interval
    /// table and were queued for replay (#3953). Set by the Darling host only, zero in Lite, which has no such table.
    /// Read once per cycle for the collection_log note, for <see cref="StoreWriteReattempts"/>'s reason.
    /// </summary>
    public int QueryStoreIntervalMisses { get; set; }

    /// <summary>
    /// #8541: databases this cycle's <c>query_store_hints</c> pass skipped because their Query Store is a readable
    /// secondary's (<c>readonly_reason</c> bit 8). Counted per database and read once per cycle, after the writes, for the
    /// collection_log note of a run that captured no database.
    /// </summary>
    public int QueryStoreSecondaryDatabases { get; set; }
}

/// <summary>
/// One database's phase split on the Azure per-database path (#2855): the connect, the open, the drain, and the residual
/// against that database's blended <c>sql:</c> total. Produced only by <see cref="CollectorContext.PerDatabasePhasesFrom"/>,
/// which returns null when the host measured nothing, so a log site cannot print half a split.
/// Log-only: the server-scoped sibling <c>ServerPhaseCost</c> is persisted because it is 1:1 with a <c>collection_log</c>
/// row, but this one is N:1 (a run visits every database), so it has no row to land on (#2860).
/// <paramref name="OtherMs"/> is carried so the four printed terms sum to the parent by construction.
/// </summary>
public readonly record struct PerDatabasePhaseSplit(long ConnectMs, long OpenMs, long DrainMs, long OtherMs);
