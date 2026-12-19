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

    /// <summary>
    /// The empty <see cref="Measurements"/> — what a host passes for a run that never reached a
    /// definition's read at all (the <c>AppliesTo</c> early-out, an enumeration that listed nothing, a
    /// cycle the wall-clock budget abandoned). Named rather than an inline empty array so those sites read
    /// as a deliberate "this run measured nothing" instead of a value somebody forgot.
    /// </summary>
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
    /// The most recent already-collected value of the definition's <c>WatermarkColumn</c>, fetched
    /// by the host from ITS store (Lite: DuckDB; Darling: Postgres) before the query is built.
    /// Null when the definition declares no watermark or nothing was collected yet.
    /// Settable (not init-only) for one host mutation: definitions with a
    /// <c>PerDatabaseWatermarkColumn</c> get this re-fetched per database inside the Azure
    /// per-database loop, right before each per-database <c>BuildQuery</c>, and per item inside the
    /// enumeration loop, right before each <c>BuildPerItemQuery</c> (see
    /// <see cref="CurrentDatabaseName"/> and <see cref="EnumerationProbeResult"/> for the other
    /// mid-cycle mutations).
    /// </summary>
    public DateTime? Watermark { get; set; }

    /// <summary>
    /// How far back an event collector (blocked process reports, long query completions, system_health
    /// events) reads when <see cref="Watermark"/> is null: on its first run, and on a run whose watermark read
    /// failed. Such a run can store again an event the store already holds, so Lite's event reads look this
    /// far back before a window's start to find the first copy (<c>StoredEventCopies</c>). The collectors and
    /// that read share this one value, so the read always looks back at least as far as a collector does.
    /// </summary>
    public static readonly TimeSpan EventFallbackWindow = TimeSpan.FromMinutes(10);

    /// <summary>
    /// Which of the definition's two watermark columns <see cref="Watermark"/> was read from (#3778): true
    /// when the host resolved it from <c>UtcWatermarkColumn</c> (the store held at least one row with the UTC
    /// twin, so the value is a UTC instant), false when it came from <c>WatermarkColumn</c> — which for the one
    /// definition that declares both means a LOCAL wall-clock stamp off pre-rung rows, and for every other
    /// definition means what it always meant, because they declare no UTC twin and the host never sets this.
    /// False whenever <see cref="Watermark"/> is null.
    ///
    /// <para>The point of carrying the frame rather than the value alone: a definition that dedups client-side
    /// compares each row's stamp against the watermark, and a comparison across frames is exactly the lie the
    /// V134 rung retired. With the frame stated, <c>CpuUtilizationCollector.ReadAsync</c> compares the row's
    /// UTC twin against a UTC watermark and its local stamp against a local one — so the first post-upgrade
    /// run (no UTC value stored yet) dedups local-to-local exactly as it did before, and every later run dedups
    /// UTC-to-UTC, which is the comparison that survives the autumn fall-back hour.</para>
    ///
    /// <para>Init-only, unlike <see cref="Watermark"/>, and that asymmetry is a stated boundary: the per-database
    /// and per-item refreshes that mutate <see cref="Watermark"/> mid-cycle read the declared column alone and
    /// would leave this flag stale if a definition ever declared a UTC twin together with a
    /// <c>PerDatabaseWatermarkColumn</c>. None does, and <c>CpuUtilizationCollectorDefinitionTests</c> pins
    /// that; the day one does, those refreshes have to carry the pair and this becomes settable with them.</para>
    /// </summary>
    public bool WatermarkFromUtcColumn { get; init; }

    /// <summary>
    /// The database the host's Azure per-database loop is currently reading, set per iteration
    /// (null outside that loop — single-connection runs and non-Azure targets). The XE collectors
    /// use it as the authoritative <c>database_name</c> for rows read on this path: a
    /// database-scoped session only ever captures its own database, so the connection's database IS
    /// the ring buffer's database — while the value parsed from the event XML can be missing
    /// (older graph shapes), and a row with a null database_name could never advance its
    /// database's watermark, re-inserting every cycle until it aged out of the ring buffer.
    /// </summary>
    public string? CurrentDatabaseName { get; set; }

    /// <summary>
    /// The ring-buffer <c>max_events_limit</c> the host's setting asks for (#8146). The loss note flags a session whose
    /// own limit is below it, because a session keeps the limit it was created with. The host sets it from its
    /// <c>xeRingBufferMaxEvents</c> / <c>xe_ring_buffer_max_events</c> setting; unset is <see cref="RingBufferTarget.DefaultMaxEvents"/>.
    /// </summary>
    public long RingBufferMaxEvents { get; init; } = RingBufferTarget.DefaultMaxEvents;

    /// <summary>
    /// True when this server's registration is an Azure SQL Database logical server, where the deadlock session is
    /// per-database and loss accounting does not apply (#8146).
    /// </summary>
    public bool AzureRegistrationIsLogicalServer { get; init; }

    /// <summary>
    /// Extension name to the schema it was created in, read from <c>pg_catalog.pg_extension</c> on the connection
    /// that is about to run the query (#6143). Null until the host has read it; the per-database path reads it again
    /// for each database, because an extension is created per database.
    /// </summary>
    public IReadOnlyDictionary<string, string>? PgExtensionSchemas { get; set; }

    /// <summary>
    /// Extension name to its <c>pg_extension.extversion</c>, read in the same catalog read as
    /// <see cref="PgExtensionSchemas"/> (#6206). Null until the host has read it; an extension that is not created in
    /// this database has no entry. A collector whose columns depend on the extension's catalog version (the stock
    /// <c>pg_stat_statements</c> view renamed its time columns at 1.8) picks its query from this, and falls back to the
    /// server major when it is not there.
    /// </summary>
    public IReadOnlyDictionary<string, string>? PgExtensionVersions { get; set; }

    /// <summary>
    /// Names of functions that <c>pg_buffercache</c> owns, read from <c>pg_proc</c> and <c>pg_depend</c> in the same catalog
    /// read as <see cref="PgExtensionSchemas"/> (#9508). Null until the host has read it. The extension's catalog version
    /// is not the test: a function is only usable when <c>pg_proc</c> shows it, and a query that names a missing function
    /// fails at parse time, so the choice has to be made before the query is built.
    /// </summary>
    public IReadOnlySet<string>? PgExtensionMemberFunctions { get; set; }

    /// <summary>True when <paramref name="functionName"/> is one the host found owned by the extension; false when it was not found or not read.</summary>
    public bool PgExtensionHasFunction(string functionName) =>
        PgExtensionMemberFunctions is not null && PgExtensionMemberFunctions.Contains(functionName);

    /// <summary>
    /// The pool-size cap for <c>pg_buffer_usage</c>, in buffers, when a caller needs a different one (#9508). Null is the
    /// collector's own <see cref="PgBufferUsageCollector.PoolCapBuffers"/>. A test drives the gate with a small cap here
    /// instead of building a 16 GB pool.
    /// </summary>
    public long? PgBufferUsagePoolCapBuffers { get; set; }

    /// <summary>The <c>extversion</c> of <paramref name="extensionName"/> in the connected database, or null when not read or not created.</summary>
    public string? PgExtensionVersion(string extensionName) =>
        PgExtensionVersions is not null && PgExtensionVersions.TryGetValue(extensionName, out var version) ? version : null;

    /// <summary>
    /// The schema of <paramref name="extensionName"/>, quoted as an identifier, for collector SQL to name the
    /// extension's objects with (#6143). Monitoring connections pin search_path to pg_catalog, so an extension object
    /// named without its schema would not resolve. An extension the host did not find (not created in this
    /// database) gives <c>pg_catalog</c>, never <c>public</c>: only a superuser can create an object there, so a
    /// same-named function or view another role put in <c>public</c> is never reached. A collector that declares the
    /// extension (<see cref="ICollectorSchemaInfo.RequiredPgExtensions"/>) and reads it does not get that far: once the
    /// host's catalog read has succeeded, it records the missing-extension outcome itself and does not send the query
    /// (#6888), because the failed query would put an ERROR line in the monitored server's log. The <c>pg_catalog</c>
    /// answer is what a query that is sent anyway would name. The host does not guess when the lookup itself fails:
    /// that run fails instead.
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
    /// Function name to the schema it was found in (#6143), for the Aurora built-ins in
    /// <see cref="AuroraFunctionNames"/>. The host fills it only from <see cref="ChoosePgFunctionSchemas"/>, so every
    /// value is <c>pg_catalog</c> or the schema pg_stat_statements was created in. Null until the host has read it.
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
    /// The one Aurora function the pg_stat_statements extension itself ships (#6143), and the argument types the
    /// collector calls it with. It is the only one that can live outside <c>pg_catalog</c>: in the schema the extension
    /// was created in, as a member of the extension. Every other Aurora built-in is in <c>pg_catalog</c> or nowhere.
    /// </summary>
    public const string StatementsExtensionAuroraFunction = "aurora_stat_statements";

    /// <summary>
    /// <see cref="StatementsExtensionAuroraFunction"/>'s argument types as <c>pg_catalog.oidvectortypes</c> prints
    /// them: the collector calls <c>aurora_stat_statements(false)</c>.
    /// </summary>
    public const string StatementsExtensionAuroraFunctionArguments = "boolean";

    /// <summary>
    /// Picks the schema for each function from the (function, schema) rows <c>pg_catalog.pg_proc</c> returned
    /// (#6143). <c>pg_catalog</c> is accepted for every function, and wins when a function is in both.
    /// <paramref name="statementsExtensionSchema"/> (the schema pg_stat_statements was created in, null when it is not
    /// created) is accepted only for <see cref="StatementsExtensionAuroraFunction"/>; the host's query returns that row
    /// only when the function is a member of the extension. A row in any other schema, or for any other function in
    /// the extension's schema, is ignored, whatever the query that produced it said.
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
    /// The most recent already-collected value of the definition's <c>NumericWatermarkColumn</c>,
    /// fetched by the host from ITS store (Lite: DuckDB; Darling: Postgres) before the query is
    /// built — the numeric (bigint) twin of <see cref="Watermark"/>, for collectors that dedup on a
    /// monotonic identity/sequence column rather than a timestamp (job_history's
    /// <c>sysjobhistory.instance_id</c>, a unique monotonic IDENTITY bigint that survives server-side
    /// purges). Null when the definition declares no numeric watermark or nothing was collected yet.
    /// Purely additive: the timestamp <see cref="Watermark"/> path is unchanged and every existing
    /// collector leaves this null.
    /// </summary>
    public long? NumericWatermark { get; init; }

    /// <summary>
    /// Set by the host ONLY when the definition's <c>WatermarkColumn</c> came back null (the hot store is
    /// empty): true when a prior SUCCESS row for this collector+server exists in the host's collection_log.
    /// Lets a definition whose all-history first-run fallback would re-scan source data already aged out of
    /// the hot store (default_trace_events re-reading .trc files whose events are in Lite's parquet archive,
    /// which <c>v_default_trace_events</c> UNIONs without dedup) tell a TRUE first run (no prior success →
    /// collect all history) from a hot store merely emptied by retention/archival (prior success → a
    /// BOUNDED recent window, never all-history). False in the common case — the host computes it only when
    /// the watermark is null, and only default_trace_events and job_history consult it.
    /// </summary>
    public bool HasCollectedBefore { get; init; }

    /// <summary>
    /// The per-server collector state the host loaded from ITS store (Lite: DuckDB; Darling: Postgres)
    /// for the keys this definition declared in <c>StateKeys</c> — the sibling of <see cref="Watermark"/>
    /// for state no MAX() over the collected rows can produce. Empty when the definition declares no
    /// keys (every collector but default_trace_events), when nothing has been stored yet, or when the
    /// state read failed: a definition MUST treat "absent" as its documented conservative path, because
    /// absent is what a first run, a restarted host, and a broken store all look like.
    /// </summary>
    public IReadOnlyDictionary<string, string> State { get; init; } = NoState;

    /// <summary>
    /// State the definition wants persisted for the NEXT cycle, written during this cycle (typically in
    /// <c>ReadAsync</c>, from a value the query itself returned) and upserted by the host once the cycle
    /// completes — so a cycle that collected zero rows still records what it observed. Nothing is written
    /// for a cycle that threw: the next run then re-reads the older state and takes its conservative
    /// path, which is the safe direction. One of the context members the definition writes back to the
    /// host (the others are <see cref="PerItemTextBudgetExceeded"/> with its
    /// <see cref="PerItemTextBytesShipped"/>/<see cref="PerItemShippedBoundary"/> companions, and
    /// <see cref="CatchupClampApplied"/>).
    /// </summary>
    public Dictionary<string, string> PendingState { get; } = new(StringComparer.Ordinal);

    /// <summary>
    /// State a definition stages for the ITEM it is reading right now (one database of a per-database run,
    /// or the single item of a server-scoped one), keyed exactly like <see cref="PendingState"/>.
    ///
    /// <para><b>The rule: state a definition stages here is saved only if this item's rows were written.</b>
    /// The host lands it into <see cref="PendingState"/> from the item's completion point, after the item's
    /// read AND write both succeeded, and drops it when the item's read, a later result set or the write
    /// throws. A definition that records how far it has read (a cursor, a ring-buffer position) must stage
    /// it here, never in <see cref="PendingState"/> directly: the per-database loops tolerate one item's
    /// failure and save <see cref="PendingState"/> as long as a sibling succeeded, so a value written
    /// straight there would advance past rows no one stored and the next run would never read them again.</para>
    ///
    /// <para>The host clears it before each item's read, so one item's staged state cannot leak into a
    /// sibling's landing. Landing and dropping go through <see cref="LandStagedItemState"/> and
    /// <see cref="DropStagedItemState"/>.</para>
    /// </summary>
    public Dictionary<string, string> StagedItemState { get; } = new(StringComparer.Ordinal);

    /// <summary>
    /// #8146: measurements a definition records for the ITEM it is reading right now, held with
    /// <see cref="StagedItemState"/> and under the same rule: they reach <see cref="Measurements"/> only when the
    /// host lands the item, and are discarded when it drops it. For a count that describes the same span as a
    /// staged position (the ring-buffer loss since the staged prior): a database whose write fails keeps its
    /// prior, so the next run counts those events again, and they must not also stay on this run's note.
    /// Every other measurement goes through <see cref="Measure"/> as before.
    /// </summary>
    public StagedMeasurements StagedItemMeasurements { get; } = new();

    /// <summary>
    /// #8146: the long-query definition's request to recreate this install's own session for the ITEM it is reading
    /// (<see cref="LongQuerySessionRecreate.StageWhenBelowSetting"/>), held under the same rule as <see cref="StagedItemState"/>:
    /// it reaches <see cref="SessionRecreates"/> only when the host lands the item, so the session is never dropped before
    /// the events it held were written.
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
    /// The labelled COUNTS this definition measured on the target during the round trip it had already
    /// made, rendered onto this run's <c>collection_log.error_message</c> by whichever host is running it
    /// (#3161). Empty for every collector that measures nothing, which leaves the column NULL exactly as
    /// before. Written through <see cref="Measure"/>; the other context members a definition writes back to
    /// the host are <see cref="PendingState"/>, <see cref="PerItemTextBudgetExceeded"/> and
    /// <see cref="CatchupClampApplied"/>.
    ///
    /// <para><b>What this is for.</b> A definition previously had NO channel into that column - every value
    /// <c>CollectorRunResult.Note</c> took was runner-authored - so a collector that could work out why it
    /// returned nothing had nowhere to put it, and the run recorded SUCCESS with a NULL note. Five issues in
    /// a row were that shape (#3030, #3109, #3114, #3153, #3154) and each had to be repaired at READ time,
    /// because read time was the only seam that existed.</para>
    ///
    /// <para><b>Counts, never verdicts</b> - see <see cref="CollectorMeasurement"/> for why the value's type
    /// is what enforces that rather than a convention. A stored conclusion is a stale gate the moment an
    /// operator acts on it, which is the failure <c>CollectorRuntimePrecondition</c> (#2546) exists to
    /// prevent; a stored count stays true and lets the read derive the verdict fresh on every call.</para>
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
    /// Records that this definition measured <paramref name="value"/> of <paramref name="label"/> - the only
    /// supported way to add to <see cref="Measurements"/>.
    ///
    /// <para><b>A repeated label ACCUMULATES rather than appending a second entry</b>, because these are
    /// counts and one context serves the whole cycle: the per-database and per-item loops call
    /// <c>ReadAsync</c>/<c>ReadItemAsync</c> once each against this same object, so a definition measures
    /// its own slice and the cycle reports the sum without every collector remembering to hold its own
    /// totals. Appending instead would render <c>events_read=3 events_read=0 events_read=11</c>, which is
    /// not a count of anything.</para>
    ///
    /// <para>Throws on a label <see cref="CollectorMeasurementNote.IsValidLabel"/> rejects. Labels are
    /// first-party constants in definition source, so that is a build-and-test-time failure rather than
    /// anything a monitored server can cause - and <c>CollectorMeasurementSeamTests.EveryMeasurementLabelInTheCollectorsIsLegal</c> walks the source
    /// so it cannot reach a release either. The renderer counts rejects instead of throwing, for a list some
    /// caller assembled by hand.</para>
    /// </summary>
    /// <para>Counts are non-negative by convention: nothing emits a negative, and the health read's detector
    /// (<c>CollectorHealthClassifier.HasMeasurements</c>) does not accept a leading <c>-</c>.</para>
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
    /// Records <paramref name="value"/> under <paramref name="label"/>, keeping the LARGER of it and any value already
    /// recorded. For a figure that is a span or a level rather than a count (#8146: the loss window and the event limit
    /// across the databases of one run), where <see cref="Measure"/>'s sum would report a span nobody waited. Same label
    /// rules as <see cref="Measure"/>.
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

    /// <summary>
    /// Test seam (#5459): makes the session <see cref="BeginStatementScrub"/> hands out, so a test can pin a budget that
    /// cannot run out on a slow runner, or one that is already spent, instead of the wall-clock 15 seconds. Production
    /// never sets it, so every read gets the usual <c>new Session()</c>.
    /// </summary>
    internal Func<SensitiveStatements.Session>? ScrubSessionFactory { get; set; }

    /// <summary>
    /// Starts the statement filter's session for ONE read call (#4348). A collector wraps each statement or plan
    /// string with the session at the line where the string first enters a row; the session judges under one
    /// 15-second budget that every string of the call shares (the limit is per session, not per string). The context adds every session's counters into the four <c>statement_scrub_*</c>
    /// measurements, written only when the cycle judged a value (a cycle that read no statement text carries none).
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
    /// The per-collector database ALLOW-LIST (#3477), already resolved through the schedule row's
    /// layering (per-server &gt; fleet-wide &gt; unscoped) by the host — empty means UNSCOPED: every
    /// database the server enumerates, exactly today's behavior. Non-empty means only the named
    /// databases, spliced into the same enumerations <see cref="ExcludedDatabases"/> rides via
    /// <see cref="DatabaseScopeFilter"/>, so the exclusion still wins and the effective set is
    /// scoped-in minus excluded. Lite never sets this (its schedule store carries no scope column),
    /// so every Lite query stays byte-identical to the unscoped form.
    /// </summary>
    public IReadOnlyList<string> DatabaseScope { get; init; } = System.Array.Empty<string>();

    /// <summary>
    /// When true, the query_stats and query_store collectors capture the execution plan text into
    /// their plan column (query_stats.query_plan_xml / query_store_stats.query_plan_text); when
    /// false they leave it NULL and the generated SQL is byte-identical to the no-plan form.
    /// Default false: Lite deliberately never captures plans (they blew out DuckDB/parquet) and
    /// never sets this flag. Darling sets it true — PostgreSQL TOAST compresses the plan text
    /// transparently. This is the shared-collector equivalent of the full Dashboard's per-collector
    /// <c>config.collection_schedule.collect_plan</c> flag (install/08_collect_query_stats.sql,
    /// install/09_collect_query_store.sql).
    /// </summary>
    public bool CapturePlanXml { get; init; }

    /// <summary>
    /// #5158: when true (and <see cref="CapturePlanXml"/> is on), <c>query_stats</c> leaves the plan out of
    /// its main query, so the SELECT is the same no-plan form Lite ships and ordinals 44/45 do not exist.
    /// <c>procedure_stats</c> does the same at module grain (offsets 0, -1; its plan ordinals are 27/28) and
    /// adds three identity columns at 27-29 in their place; its fetch is <c>ProcedureStatsCollector.BuildPlanFetchQuery</c>.
    /// The host then fetches plan XML in a second target query, <c>QueryStatsCollector.BuildPlanFetchQuery</c>,
    /// for only the statement plans it has not already committed. Inline capture renders and ships about
    /// 200 plans every run whether or not the store holds them (one large store: 54 GB/h rendered and
    /// 29 GB/h shipped against 1.1 GB/h of distinct plans). Default false: every collector's SQL and
    /// behavior are unchanged until a host sets it.
    /// </summary>
    public bool DeferPlanXmlFetch { get; init; }

    /// <summary>
    /// #7419: when true, <c>query_stats</c> returns NULL for <c>query_text</c> in its main query, and the host reads the text of
    /// the kept rows it holds no digest for in a second target query, <c>QueryStatsCollector.BuildTextFetchQuery</c>. The
    /// main query still applies <c>sys.dm_exec_sql_text</c>, because the collector's own-statement filter and the host object
    /// name read it, so what the host saves is the <c>SUBSTRING</c> and the transfer of text for rows the store already knows.
    /// A host that sets it must set <c>Row.QueryText</c> or <c>Row.KnownTextDigest</c> on every row it wants stored with a text.
    /// Default false, so Lite, which stores the text on every row, keeps its read and its SQL byte for byte.
    /// </summary>
    public bool DeferTextFetch { get; init; }

    /// <summary>
    /// #9533: the read watermark <c>QueryStatsCollector.BuildQuery</c> took for this run (null when it took none), left for the same
    /// run's read to judge against the server's own clock and to refresh. Set by the definition, once per query it builds.
    /// </summary>
    internal ReadWatermark? ReadWatermarkTaken { get; set; }

    /// <summary>
    /// #5158: when true, <c>procedure_stats</c> appends the three plan-identity columns (<c>plan_statement_count</c>,
    /// <c>plan_last_statement_compile</c>, <c>plan_generation_sum</c>) to its SELECT, so a host can recognize the
    /// plans it holds. With <see cref="CapturePlanXml"/> on and <see cref="DeferPlanXmlFetch"/> off they follow the
    /// inline plan columns (ordinals 29-31) and the plans render exactly as without the flag: this is how a host
    /// measures whether its identity would have recognized plans it just rendered, without changing what is stored.
    /// With <see cref="CapturePlanXml"/> off they stand alone at ordinals 27-29, which lets a host that defers its
    /// plan fetch recognize plans on a cycle that renders none. Default false: no collector's SQL changes until a
    /// host sets it.
    /// </summary>
    public bool PlanIdentityColumns { get; init; }

    /// <summary>
    /// Whether this target has granted <c>pg_read_binary_file</c> (#4046 part 1c), resolved by the host
    /// through <see cref="PgReadBinaryFileCapability.IsGrantedAsync"/> BEFORE <c>BuildQuery</c> runs, for
    /// the three collectors that read <see cref="PgServerLogTail"/>'s tail. False (the default, and what
    /// every host that never sets this leaves it at) keeps today's <see cref="PgServerLogTail.TailCteSql"/>
    /// route; true switches <c>BuildQuery</c> to <see cref="PgServerLogTail.TailCteBinarySql"/>. Settable
    /// rather than init-only because the host resolves it on the connection it is about to hand the
    /// definition, the same shape as <see cref="CurrentDatabaseName"/> and <see cref="Watermark"/>.
    /// </summary>
    public bool PgReadBinaryFileGranted { get; set; }

    /// <summary>
    /// Whether the monitoring login can execute <c>pg_current_logfile(text)</c> (#12102), resolved by the host through
    /// <see cref="PgCurrentLogFileCapability.IsGrantedAsync"/> BEFORE <c>BuildQuery</c> runs. False (the default) makes
    /// <see cref="PgServerLogTail.WithResume"/> send the tail without the call, picking the file by modification time as
    /// before #12102, because a login without the grant fails the whole statement with 42501 otherwise. True keeps the
    /// call, so the file the server names is read first.
    /// </summary>
    public bool PgCurrentLogFileGranted { get; set; }

    /// <summary>
    /// Whether the monitoring login can execute <c>pg_control_checkpoint()</c> (#12106), resolved by the host through
    /// <see cref="PgControlCheckpointCapability.IsGrantedAsync"/> BEFORE <c>BuildQuery</c> runs. False (the default) sends the
    /// write-stats timeline column as a NULL, because a login without the grant fails the whole statement with 42501 otherwise.
    /// </summary>
    public bool PgControlCheckpointGranted { get; set; }

    /// <summary>
    /// How many bytes the text log tails move their read start forward (#4735), 0 for an ordinary read. A read with
    /// no saved position starts <see cref="PgServerLogTail.TailBytes"/> before the end of the file, and PostgreSQL
    /// refuses a <c>pg_read_file</c> slice whose first byte is inside a multi-byte character (22021). The host
    /// repeats the read with 1, then 2, then 3 here, and <see cref="PgServerLogTail.WithResume"/> binds it.
    /// </summary>
    public int PgLogReadShiftBytes { get; set; }

    /// <summary>
    /// Whether this target's <c>log_destination</c> includes <c>csvlog</c> (#4053 part a1b), resolved by the
    /// host through <see cref="PgLogFormatCapability.IsCsvlogEnabledAsync"/> BEFORE <c>BuildQuery</c> runs, for
    /// <c>pg_log_events</c> alone — the deadlock and plan-capture collectors never read this. False (the
    /// default) keeps today's stderr route via <see cref="PgServerLogTail.TailCteSql"/>; true switches
    /// <c>PgLogEventsCollector.BuildQuery</c> to the csvlog pair built on <see cref="PgServerLogTail.TailCsvCteSql"/>.
    /// Settable rather than init-only for the same reason <see cref="PgReadBinaryFileGranted"/> is: the host
    /// resolves it on the connection it is about to hand the definition.
    /// </summary>
    public bool PgLogUsesCsvlog { get; set; }

    /// <summary>
    /// Whether this target's <c>log_destination</c> includes <c>jsonlog</c> (#4053 part a2), resolved by the
    /// host through <see cref="PgLogFormatCapability.IsJsonlogEnabledAsync"/> BEFORE <c>BuildQuery</c> runs, for
    /// <c>pg_log_events</c> alone — the deadlock and plan-capture collectors never read this. False (the
    /// default) leaves <see cref="PgLogUsesCsvlog"/> to decide between the csvlog and stderr routes; true
    /// switches <c>PgLogEventsCollector.BuildQuery</c> to the jsonlog pair built on
    /// <see cref="PgServerLogTail.TailJsonCteSql"/>/<see cref="PgServerLogTail.TailJsonCteBinarySql"/>, ahead of
    /// both siblings — jsonlog wins when more than one is configured, for the reason
    /// <see cref="PgLogFormatCapability"/>'s own remarks give. Settable rather than init-only for the same
    /// reason <see cref="PgReadBinaryFileGranted"/> is: the host resolves it on the connection it is about to
    /// hand the definition.
    /// </summary>
    public bool PgLogUsesJsonlog { get; set; }

    /// <summary>
    /// This target's server-wide <c>log_error_verbosity</c> (#12075), resolved by the host through
    /// <see cref="PgLogFormatCapability.ErrorVerbosityAsync"/> BEFORE <c>BuildQuery</c> runs, after
    /// <see cref="PgLogUsesCsvlog"/> and only for <c>pg_log_events</c>. It passes it to the stderr reader, which takes a SQLSTATE front off a
    /// message only when it is <see cref="PgLogErrorVerbosity.Verbose"/>, or <see cref="PgLogErrorVerbosity.Unknown"/> and the
    /// entry carries a <c>LOCATION:</c> line. Unknown (the default) is what every host that never sets it leaves it at.
    /// </summary>
    public PgLogErrorVerbosity PgLogErrorVerbosity { get; set; }

    /// <summary>
    /// The login the service connects to this PostgreSQL target as (#12086), set by the host for the log collectors from the target's
    /// connection string. <c>pg_log_events</c> leaves out of the slow-statement family the wait sampler's own sleep statements that
    /// run under it (<see cref="PgSlowStatementEventParser.IsSamplerSleep"/>). Null (the default) is what a host that never sets it
    /// leaves, and then only a line that names no user is judged by its statement text.
    /// </summary>
    public string? PgMonitoringLogin { get; set; }

    /// <summary>
    /// Set by the stderr reader (#12078) when the entries it read are in the other format than
    /// <see cref="PgLogErrorVerbosity"/> names (<see cref="PgLogEntryAssembler.SawTheOtherFormat"/>), so the host asks the
    /// target for the setting again, at most once in the cache's lifetime, on its next cycle. The setting still decides how
    /// the entries of that read are read. False (the default) is what every host and every read in the cached format leaves.
    /// </summary>
    public bool PgLogErrorVerbosityReread { get; set; }

    /// <summary>
    /// The <see cref="Encoding"/> to decode the binary route's bytes with (#4062) — the connected database's own
    /// <c>server_encoding</c>, mapped by <see cref="PgServerEncoding.TryGet"/>. Set alongside
    /// <see cref="PgReadBinaryFileGranted"/> in <c>DarlingCollectorRunner.ResolvePgReadBinaryFileGrantAsync</c>.
    /// Null whenever <see cref="PgReadBinaryFileGranted"/> is false: a caller must never read the bytea as text
    /// without checking the grant first, and a null encoding here is one more way that mistake fails loudly
    /// instead of silently defaulting to UTF-8.
    /// </summary>
    public Encoding? PgLogEncoding { get; set; }

    /// <summary>
    /// How a log reader asks the target to prove the time of lines stamped in a NAMED local zone (#6866). Set by the
    /// host for the collectors that read a PostgreSQL server log, on a connection of its own, since the log read
    /// holds the main one open while it parses. Null (the default, and every host that never sets it) keeps the
    /// refusal for a target whose <c>log_timezone</c> is not UTC. See <see cref="PgLogNamedZone"/>.
    /// </summary>
    public PgLogZoneResolver? PgLogZoneResolver { get; set; }

    /// <summary>
    /// Whether this target has granted read access to <c>pg_file_settings</c> (#4251), resolved by the host
    /// through <see cref="PgFileSettingsCapability.IsReadableAsync"/> BEFORE <c>BuildQuery</c> runs, for
    /// <see cref="PgServerConfigCollector"/> alone. False (the default) keeps today's query, which computes
    /// <c>pending_restart</c> from <c>pg_settings</c> alone — the value that reads false from a connection
    /// opened after a reload, because that column is backend-local. True switches
    /// <c>PgServerConfigCollector.BuildQuery</c> to the query that also folds in
    /// <c>pg_file_settings</c>, which is read from the file and does not have that blind spot. Settable
    /// rather than init-only for the same reason <see cref="PgReadBinaryFileGranted"/> is: the host resolves
    /// it on the connection it is about to hand the definition.
    /// </summary>
    public bool PgFileSettingsReadable { get; set; }

    /// <summary>
    /// The store's log-hash key (#4004): the secret the <c>pg_log_events</c> collector keys its two stored identities
    /// with, <c>raw_line_hash</c> and <c>statement_fingerprint</c>. The host loads it once at start from outside the
    /// store and hands the same instance to every run. Null means the host has none (Lite never collects PostgreSQL
    /// logs; a Darling service whose key file could not be used refuses): the collector then refuses to run before it
    /// touches the target, rather than hashing without a key.
    /// </summary>
    public PgLogHashKey? LogHashKey { get; init; }

    /// <summary>
    /// When true, the query_store payload leaves <c>query_sql_text</c> NULL and the host is responsible
    /// for resolving statement text through <see cref="QueryStoreCollector.BuildTextFetchByIdsQuery"/> instead
    /// (#2150). Default false, which keeps the text inline exactly as it ships today.
    ///
    /// <para><b>Why the text has to leave that projection.</b> The payload selects it inside a
    /// <c>TOP ... WITH TIES ... ORDER BY last_execution_time</c>, and a Top-N Sort carries every output
    /// column through the sort while reading ALL of its input before emitting a row — so choosing the rows
    /// to ship materialized <c>nvarchar(max)</c> text for the entire qualifying set. Measured on a
    /// purpose-built Azure SQL DB store with #2210's plan XML already gone, the ONE column being the only
    /// difference: time-to-first-row 4.67s against 0.45s at 1,505 rows, 5.02s against 0.57s at 4,037.
    /// Neither knob bounds it — <c>TOP (500)</c> measured the same as <c>TOP (50000)</c>, and wall time was
    /// flat from a 4 MB to a 256 MB client budget, because the server finishes before the client sees a
    /// byte.</para>
    ///
    /// <para><b>Why this is a flag and not simply removed</b>, which is the part worth being careful about:
    /// Lite stores that text inline in DuckDB and its grid reads it from there, so nulling the column
    /// unconditionally would blind Lite. Gated, the emitted column keeps its ORDINAL either way — same
    /// shape, one value — which is the pattern the version-gated columns in this collector already use, and
    /// it means a host that has not built text storage keeps working unchanged.</para>
    /// </summary>
    public bool FetchQueryTextSeparately { get; init; }

    /// <summary>
    /// Whether this cycle's query_store payload includes the OPEN Query Store interval (#2312). Default
    /// true — today's behavior for every caller that never touches it. When false, the interval
    /// pre-filter adds <c>i.end_time &lt;= SYSUTCDATETIME()</c>, shipping only CLOSED intervals — which
    /// are immutable and therefore final on first collection, while the open interval's cumulative
    /// snapshot is the whole re-read bill on a big primary (40–110 s per run measured). Set PER ITEM by
    /// the hosts' per-database watermark delegates from
    /// <see cref="QueryStoreOpenIntervalState.ShouldIncludeOpenInterval"/>, like <see cref="Watermark"/>;
    /// mutable (not init) for exactly that reason. Only the query_store payload reads it.
    /// </summary>
    public bool IncludeOpenInterval { get; set; } = true;

    /// <summary>
    /// Whether the server's <c>query_store_replica</c> setting is set (#6254). The query_store enumeration reads
    /// each database's flush interval only then; with it false the enumeration is today's. Set once per run by the host, before <see cref="QueryStoreCollector.BuildEnumerationQuery"/>.
    /// </summary>
    public bool QueryStoreReplicaConfigured { get; set; }

    /// <summary>
    /// Which connection this item's query_store read goes to (#6254): the primary (default, today's read) or the
    /// readable replica. Set PER ITEM from the routing decision (<see cref="QueryStoreReplicaRouting.Decide"/>), like
    /// <see cref="Watermark"/>. The read itself is the same statement on either connection.
    /// </summary>
    public QueryStoreReadSource QueryStoreReadSource { get; set; } = QueryStoreReadSource.Primary;

    /// <summary>
    /// L, the look-back this item's cutoff already includes (#6254, #6279); zero when the read keeps today's
    /// cutoff. Set per item from <see cref="QueryStoreRouteDecision.LookBack"/>. A nonzero value also means the
    /// item's rows go through <see cref="QueryStoreShipGuard"/>.
    /// </summary>
    public TimeSpan QueryStoreLookBack { get; set; }

    /// <summary>
    /// Whether this item's read may stage the <c>qsowm:</c> open-interval stamp (#2312). True by default; false
    /// for a replica read (<see cref="QueryStoreRouteDecision.StageOpenIntervalStamp"/>), which always includes the
    /// open interval and must not start the primary's 30-minute throttle (#6254).
    /// </summary>
    public bool StageQueryStoreOpenIntervalStamp { get; set; } = true;

    /// <summary>
    /// When true (the default — today's behavior), the default_trace_events collector records
    /// Object:Created/Altered/Deleted schema-change (DDL) events; when false its
    /// <c>@include_object_ddl</c> gate drops that entire slice while leaving every other curated
    /// category (file auto-grow/shrink stalls, ErrorLog, security audits, Server Memory Change)
    /// untouched. The shared-collector equivalent of the full Dashboard proc's
    /// <c>@include_object_events</c> (install/29_collect_default_trace.sql). Default true so Lite is
    /// unchanged — it never sets this flag; Darling sets it from darling.json's
    /// <c>collectSchemaChangeEvents</c> to silence the flood a create/drop-happy workload produces
    /// (e.g. HammerDB's TPC-H Query 15 creates and drops a <c>revenue</c> view thousands of times,
    /// and the collector faithfully records every Object:Created/Object:Deleted).
    /// </summary>
    public bool CollectSchemaChangeEvents { get; init; } = true;

    /// <summary>
    /// Host-configured perfmon counter override (Lite: perfmon_counters.json). Null means the
    /// definition's curated default list applies.
    /// </summary>
    public IReadOnlyList<string>? PerfmonCounterOverride { get; init; }

    /// <summary>
    /// The name of this install's long-query completions session (#4961), made by the host from its product and its
    /// install id (<see cref="LongQueryCompletionsCollector.XeSessionNameFor"/>). Only the long-query definition reads
    /// it. Null when the host has no install id: the host then has no session to read, and says so as a fault before the
    /// read, so the definition does not fall back to another install's name.
    /// </summary>
    public string? LongQuerySessionName { get; init; }

    /// <summary>
    /// The session the deadlock or blocked-process read names in the database being read (#4961): the shared name, or this
    /// install's own when the host's ensure fell back to it there. Set by the host's per-database loop beside
    /// <see cref="CurrentDatabaseName"/>, because the choice is per database. Null reads the shared name, which is every
    /// server-scoped read and a database the ensure has not reached yet. Only the deadlock and blocked-process definitions
    /// read it, and they refuse any name that is neither the shared name nor an own name of their capture.
    /// </summary>
    public string? AlwaysOnSessionName { get; set; }

    /// <summary>
    /// Host override for the per-item text byte budget (#2164), in BYTES. Null keeps the definition's
    /// own <see cref="ICollectorDefinition{TRow}.PerItemTextByteBudget"/> — which is what Lite passes,
    /// so its behavior is unchanged. Darling supplies this from the store's operator knob.
    ///
    /// <para>Why a knob at all: the budget's job is bounding memory, and the compile-time 64 MB was
    /// sized for a same-region client. Over a cross-region link the same 64 MB is a MINUTE of the
    /// monitored server holding one query open draining to the client (ASYNC_NETWORK_IO), which is
    /// tenant-visible on small hardware — the 2026-08-10 field case. A smaller budget costs catch-up
    /// latency, never data, because #1960's boundary-group completion makes every cut resumable.</para>
    ///
    /// <para>Composes multiplicatively with the host's fleet sweep width — peak transient is
    /// approximately (concurrent sweeps) × (this budget) — which is why both are operator knobs on
    /// the same store rung and why their UI hints name each other (#2170).</para>
    /// </summary>
    public int? TextByteBudgetOverride { get; init; }

    /// <summary>
    /// Result of the definition's enumeration probe (see
    /// <c>ICollectorDefinition.BuildEnumerationProbe</c>), set by the host between enumeration
    /// and the per-item loop. Null when the definition declares no probe, the probe failed, or
    /// it returned SQL NULL — the definition falls back to its documented default (query_store:
    /// PRODUCTVERSION 13). One of the context members the host mutates mid-cycle (the others are
    /// <see cref="Watermark"/> and <see cref="CurrentDatabaseName"/>, set per database inside the
    /// Azure per-database loop).
    /// </summary>
    public object? EnumerationProbeResult { get; set; }

    /// <summary>
    /// Truncation signal for the per-item text-byte budget (#1556), set by a definition's read method
    /// when it stops reading a database's rows because its
    /// <see cref="ICollectorDefinition{TRow}.PerItemTextByteBudget"/> was reached, and read back by the
    /// host to surface the collection WARNING. Written per database (each definition that enforces a
    /// budget resets it at the top of its read), so the host reads it immediately after the read
    /// returns — on the enumerated path from <c>ReadItemAsync</c>, and on the Azure per-database path
    /// from <c>ReadAsync</c> (#1836). False in the common case — only budgeted collectors touch it.
    /// </summary>
    public bool PerItemTextBudgetExceeded { get; set; }

    /// <summary>
    /// <c>Proc [Database Id = N Object Id = M]</c> pairs this cycle's events turned out to need resolved
    /// (#3307), filled by a definition's read method and read back by its
    /// <see cref="ICollectorDefinition{TRow}.BuildSupplementalQuery"/>. Those two run against THIS object,
    /// in that order, on the single-connection path — which is what lets one batched lookup serve every
    /// event a cycle produced without the definition holding state of its own.
    ///
    /// <para>Empty in the common case: only <c>deadlocks</c> and <c>blocked_process_report</c> fill it, and
    /// only when a captured statement actually came from a procedure invoked as an RPC. An empty list means
    /// <c>BuildSupplementalQuery</c> returns null and the cycle costs no extra round trip.</para>
    ///
    /// <para>The Azure SQL DB per-database path fills it and never drains it — the host runs no
    /// supplemental there — so those rows keep the raw placeholder. That is the documented degradation
    /// rather than a separate outcome: <c>OBJECT_NAME</c> cannot read another database's metadata on Azure
    /// SQL DB anyway, so the lookup would return NULL for exactly the rows the placeholder survives on.</para>
    /// </summary>
    public List<ProcPlaceholderId> ProcPlaceholderIds { get; } = new();

    /// <summary>
    /// #8865: the SQL Server error log read <c>database_protection</c> decided on, set by its <c>ReadAsync</c> and drained by its
    /// <c>BuildSupplementalQuery</c>, so the supplemental reads exactly the logs the primary pass planned. Null when there is
    /// nothing to read: a platform-managed target (Azure SQL Database, Managed Instance), or a pass that listed no databases.
    ///
    /// <para>Like <see cref="ProcPlaceholderIds"/> it lives on the single-connection path only: the Azure SQL DB per-database loops
    /// never set it, so no supplemental runs there and the rows keep the state the read gave them.</para>
    /// </summary>
    public DatabaseProtectionErrorLogState.ErrorLogPlan? DatabaseProtectionErrorLogPlan { get; set; }

    /// <summary>
    /// #9529: the host's store of the estimated plans <c>query_snapshots</c> fetched recently, so a statement that
    /// is still running is not asked for the same plan every minute. Only that definition reads it. Null (the
    /// default, and what the on-demand live reads leave it at) means nothing is reused: every plan is fetched,
    /// under the per-run cap, and the SQL binds no plan-key parameters.
    /// </summary>
    public QuerySnapshotPlanCache? SnapshotPlanCache { get; init; }

    /// <summary>
    /// #9529: the plans <c>query_snapshots</c> named as already held when it built this run's query, keyed by plan
    /// key. Set by its <c>BuildQuery</c> from <see cref="SnapshotPlanCache"/> and read by its <c>ReadAsync</c>,
    /// so a row the target was told to skip is filled from exactly the set the query named, whatever another run
    /// does to the cache in between. Null when no cache was supplied.
    /// </summary>
    public IReadOnlyDictionary<string, string>? SnapshotKnownPlans { get; set; }

    /// <summary>
    /// Milliseconds spent waiting for <c>ExecuteReaderAsync</c> to return for the item just read (#2164),
    /// set by the host around the open. Splits a batch's server time into the part the client cannot
    /// influence and the part it can:
    ///
    /// <para>For a multi-statement batch like query_store's staged shape, ADO.NET returns the reader only
    /// when the first ROWSET is available — so this number spans every preceding non-rowset statement (the
    /// <c>SELECT … INTO #pm_qs_slice</c> aggregate) plus the final select's time-to-first-row. The
    /// remaining time, drain, is row streaming the client's byte budget and read loop actually govern.</para>
    ///
    /// <para>Why it exists: cutting the byte budget 64 MB → 12 MB on a production server moved bytes 5x and
    /// the batch clock ~0%, which said the dominant term is upstream of shipping — but the single blended
    /// <c>sql:</c> number could not prove WHICH statement, so any next fix would have been a guess. Zero
    /// when the host does not measure it (Lite today), so a zero must never be read as "instant".</para>
    /// </summary>
    public long PerItemOpenMs { get; set; }

    /// <summary>
    /// True once the host has measured this item's phases (#2854) — the enumerated twin of the
    /// server-scoped <c>ServerPhasesMeasured</c> flag, and set from the same <c>finally</c> that stamps
    /// <see cref="PerItemOpenMs"/> so a faulting open still declares itself measured.
    ///
    /// <para>Exists because the log site previously gated on <c>PerItemOpenMs &gt; 0</c>, which conflates
    /// two opposite states: an open that was genuinely instant, and one that never ran. Both read as zero,
    /// so the split line — the only per-database attribution there is — was suppressed in exactly the case
    /// worth reading. A host that measures nothing leaves this false and prints nothing, which is the
    /// honest answer; a host that measures an instant open prints <c>open:0ms</c>, which is a measurement.</para>
    /// </summary>
    public bool PerItemPhasesMeasured { get; set; }

    /// <summary>
    /// Milliseconds the SERVER-SCOPED read's <c>ExecuteReaderAsync</c> took (#2851) — the twin of
    /// <see cref="PerItemOpenMs"/> for the path that collects a whole server in one query rather than
    /// enumerating databases. Separate from <see cref="PerItemOpenMs"/> rather than reusing it because the
    /// enumerated log site gates on <c>PerItemOpenMs &gt; 0</c>: sharing the field would make a server-scoped
    /// run start printing a per-database line it has no database name for.
    ///
    /// <para>Exists because the largest collector on the fleet could not be attributed at all. procedure_stats
    /// runs 4,900ms p50 on use1 while the same query, run from the same box against the same target, takes
    /// 247ms — an 18.8x gap with the box at 4% CPU, and no way to tell whether it was the execute, the drain,
    /// or neither. Zero when the host does not measure it, so a zero must never be read as "instant" — see
    /// the ServerPhasesMeasured flag that gates the log line.</para>
    /// </summary>
    public long ServerScopeOpenMs { get; set; }

    /// <summary>
    /// Milliseconds the server-scoped <c>ReadAsync</c> took (#2851) — row streaming. Measured on its own
    /// stopwatch rather than inferred as the residual, so that the residual means something: on the
    /// enumerated path drain IS the residual (see <see cref="DrainMsFrom"/>) and therefore silently absorbs
    /// query building, command construction and the supplemental query. Here those are separated out, so a
    /// large residual is a finding about our own code rather than an artifact of the definition.
    /// </summary>
    public long ServerScopeDrainMs { get; set; }

    /// <summary>
    /// Rows the server-scoped drain actually delivered (#2864), counted by
    /// <see cref="DrainCountingDataReader"/> rather than by the collector's own loop.
    ///
    /// <para>Distinct from the run's stored row count, and that distinction is the point: an abandoned cycle
    /// ships nothing, so <c>rows_collected</c> is 0 whether the target sent no rows at all or sent 149 and
    /// then went quiet. Those two are a stalled target and a stalled stream, and they want different fixes.
    /// -1 means the host did not wrap the reader — a value no real count can take, so "not measured" cannot
    /// be misread as "delivered nothing".</para>
    /// </summary>
    public long ServerScopeRowsRead { get; set; } = -1;

    /// <summary>
    /// UTF-16 payload bytes the server-scoped drain delivered (#2864) — the string and binary getters only,
    /// NOT the wire size, which no <c>DbDataReader</c> exposes. Honest scope and the useful one: the
    /// collectors this exists for are dominated by a single large text column, so string bytes are the
    /// payload to within a rounding error. -1 when unmeasured, for the reason above.
    /// </summary>
    public long ServerScopeBytesRead { get; set; } = -1;

    /// <summary>
    /// The drain stopwatch's reading at the LAST successful read (#2864). Subtract it from
    /// <see cref="ServerScopeDrainMs"/> and you have how long the reader sat with nothing arriving, which is
    /// the figure that separates a slow stream from a stalled one — both of which otherwise end at the
    /// wall-clock budget with a positive row count. -1 when no row ever arrived OR when unmeasured; the row
    /// count above disambiguates those two, and 0 is left free because "row 1 arrived instantly" is a real
    /// answer that must not collide with a sentinel.
    /// </summary>
    public long ServerScopeLastReadMs { get; set; } = -1;

    /// <summary>
    /// The monitored target's own session identifier for this run (#2864) — SQL Server's SPID, PostgreSQL's
    /// backend pid. Null when the provider does not expose one.
    ///
    /// <para>Read from the open connection as a property, NOT by issuing <c>SELECT @@SPID</c>: a round trip
    /// per collector per server per cycle is ~25,000 extra queries an hour against the fleet to record a
    /// number the client already has. The value is what makes a stalled run joinable to everything else the
    /// tool collects — <c>waiting_tasks</c>, <c>dmv_blocking_snapshot</c> and <c>query_snapshots</c> all
    /// carry a session id, so without it a retrospective "what was OUR session waiting on" cannot be asked
    /// even where the snapshot that would answer it was captured.</para>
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
    /// Milliseconds <c>OpenDatabaseConnectionAsync</c> took for the database just read (#2855) — the phase
    /// that exists only on this path. Its own term rather than part of the open, because the two have
    /// different fixes and different owners: a slow connect is login, TLS handshake and Azure gateway
    /// redirect, which pooling and connection reuse address, while a slow
    /// <see cref="PerDatabaseOpenMs"/> is server-side work before the first row, which they do not touch.
    ///
    /// <para>Zero when the host does not measure it (Lite today), so a zero must never be read as
    /// "instant" — see <see cref="PerDatabasePhasesMeasured"/>, which is what separates those.</para>
    /// </summary>
    public long PerDatabaseConnectMs { get; set; }

    /// <summary>
    /// Milliseconds the per-database <c>ExecuteReaderAsync</c> took (#2855) — the same contract as
    /// <see cref="PerItemOpenMs"/> and <see cref="ServerScopeOpenMs"/> on their own paths: the reader
    /// returns only when the first rowset is available, so this spans every preceding non-rowset statement
    /// plus time-to-first-row, and no client-side byte budget can shorten it.
    /// </summary>
    public long PerDatabaseOpenMs { get; set; }

    /// <summary>
    /// Milliseconds the per-database <c>ReadAsync</c> took (#2855) — row streaming, which the read loop and
    /// the byte budget do govern. Measured on its own stopwatch rather than inferred as the residual, the
    /// <see cref="ServerScopeDrainMs"/> discipline: if drain were the residual it would silently absorb
    /// query building, command construction and the trailing probe-failure rowset, and then a large residual
    /// would say nothing about our own code.
    /// </summary>
    public long PerDatabaseDrainMs { get; set; }

    /// <summary>
    /// True once the host has measured this database's phases (#2855) — the per-database twin of
    /// <see cref="PerItemPhasesMeasured"/> and <c>ServerPhasesMeasured</c>, set from the same
    /// <c>finally</c> that stamps <see cref="PerDatabaseConnectMs"/> so a faulting connect still declares
    /// itself measured and still reports what it burned.
    ///
    /// <para>A flag rather than a <c>SomeMs &gt; 0</c> test, for the #2854 reason those two carry: a
    /// genuinely instant phase and a host that measured nothing both read as zero, and gating on the value
    /// suppresses the split for the first — the case most worth reading, because a connect that cost nothing
    /// is what makes the rest of the line interpretable. A host that measures nothing leaves this false and
    /// prints nothing, which is the honest answer; a host that measures a pooled connect prints
    /// <c>connect:0ms</c>, which is a measurement.</para>
    /// </summary>
    public bool PerDatabasePhasesMeasured { get; set; }

    /// <summary>
    /// The part of the database's blended <c>sql:</c> total that is none of the three phases: command
    /// construction, the trailing probe-failure rowset the payload contract may carry, and the TEARDOWN of
    /// the reader, command and connection — the last of which is named because it is not incidental here.
    /// One connection per database means one close per database, and the host's stopwatch is still running
    /// when it happens. The watermark read and <c>BuildQuery</c> are NOT in it: on this path they run before
    /// the stopwatch starts, so they are outside the parent as well as outside the phases.
    ///
    /// <para>Lives here rather than at the log site so the subtraction has one definition and a test can pin
    /// the shipped arithmetic instead of a copy, the <see cref="DrainMsFrom"/> discipline. Clamped at zero:
    /// three separate stopwatches can overshoot the parent by a millisecond or two, and that must print as
    /// zero rather than as a negative term that makes the whole line look broken.</para>
    /// </summary>
    public long PerDatabaseOtherMsFrom(long databaseSqlMs) =>
        Math.Max(0, databaseSqlMs - PerDatabaseConnectMs - PerDatabaseOpenMs - PerDatabaseDrainMs);

    /// <summary>
    /// The database's split as one value, or NULL when this host did not measure it (#2855) — the
    /// expression the log site gates on, so "no split" and "no line" are the same decision made once.
    ///
    /// <para>Gated on <see cref="PerDatabasePhasesMeasured"/> and never on a figure being non-zero, and
    /// returned as ONE value rather than four loose numbers for the <c>ServerPhases</c>/<c>FanoutCost</c>
    /// reason: a caller that can take three of the four terms can print a decomposition that does not add
    /// up. Because the residual is defined against the parent, the parent is a parameter rather than
    /// another field — there is no stored copy that can drift from the total it completes.</para>
    /// </summary>
    public PerDatabasePhaseSplit? PerDatabasePhasesFrom(long databaseSqlMs) =>
        PerDatabasePhasesMeasured
            ? new PerDatabasePhaseSplit(
                PerDatabaseConnectMs, PerDatabaseOpenMs, PerDatabaseDrainMs, PerDatabaseOtherMsFrom(databaseSqlMs))
            : null;

    /// <summary>
    /// Milliseconds the item's watermark refresh took (#2164), set by the host when it runs one. This is NOT
    /// server think-time or streaming — for query_store it is a STORE read (and on the catch-up/adaptive
    /// path a store write too), yet the driver's <c>sql:</c> stopwatch starts before it. Measured so it can
    /// be subtracted rather than silently inflating drain, which would corrupt the one number this
    /// instrumentation exists to make trustworthy. Zero when the host runs no per-item watermark.
    /// </summary>
    public long PerItemWatermarkMs { get; set; }

    /// <summary>
    /// Milliseconds the item's separate plan-XML fetch took (#2312 investigation), set by the host that
    /// runs one (Darling; Lite has no separate fetch and leaves it zero). The fetch is INSIDE the driver's
    /// per-item <c>sql:</c> stopwatch but is neither open nor drain — it is its own query against
    /// <c>sys.query_store_plan</c>, and on a database with a huge Query Store catalog it can dominate the
    /// whole item (omega-01: a 0-row closed-only cycle still cost 298s, and the blended number could not say
    /// where). Measured so drain stops absorbing it, exactly the #2164 argument one seam further down.
    /// </summary>
    public long PerItemPlanFetchMs { get; set; }

    /// <summary>
    /// #5158: how many statement plans the host actually rendered on the monitored server this pass, with
    /// <see cref="DeferPlanXmlFetch"/> on. A row whose plan the host already held is not counted. Zero when
    /// the fetch is not deferred, which is also when every row carries its inline plan.
    /// </summary>
    public int PerItemPlanRenderedRows { get; set; }

    /// <summary>#5158: the measured plan size, in bytes, of the plans counted by <see cref="PerItemPlanRenderedRows"/>, over-cap plans included.</summary>
    public long PerItemPlanRenderedBytes { get; set; }

    /// <summary>
    /// Milliseconds the item's separate statement-text fetch took (#2150's fetch, split out for the #2312
    /// investigation) — same contract as <see cref="PerItemPlanFetchMs"/>: inside <c>sql:</c>, not drain,
    /// zero when the host runs no separate fetch.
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
    /// Milliseconds of <see cref="PerItemPlanFetchMs"/> spent on the touch/probe round trip that decides
    /// which plans are still owed — the STORE half that runs before any target query is issued.
    /// <para>Round trip ONLY since #2819: the fetch borrows the collector body's connection rather than
    /// opening one, so this no longer carries a connection acquisition. It used to, and that acquisition was
    /// the overwhelming majority of it — treat any pre-#2819 reading of this field as mostly pool wait.</para>
    /// </summary>
    public long PerItemPlanProbeMs { get; set; }

    /// <summary>
    /// Milliseconds of <see cref="PerItemPlanFetchMs"/> spent in the TARGET statements only, summed across
    /// chunks: <c>ExecuteReaderAsync</c> plus the row-read loop against <c>sys.query_store_plan</c>. This is
    /// the number a hint on that query can move, and the only one comparable to a benchmark of the statement.
    /// </summary>
    public long PerItemPlanTargetMs { get; set; }

    /// <summary>
    /// Milliseconds of <see cref="PerItemPlanFetchMs"/> spent writing the fetched plans back to the store.
    /// </summary>
    public long PerItemPlanWriteMs { get; set; }

    /// <summary>Target statements issued for the plan fetch (chunk count) — 0, 1 or 2 at today's cap.</summary>
    public int PerItemPlanChunks { get; set; }

    /// <summary>
    /// Plan ids the fetch attempted this pass. Paired with <see cref="PerItemPlanTargetMs"/> it gives a
    /// per-id cost, which is the only honest way to compare a cold production pass against a benchmark run
    /// over hot recently-executed plans — the two differ by orders of magnitude and the totals alone hide it.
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
    /// Plan references handed to the touch/probe round trip this pass — the probe's INPUT size, which is
    /// what <see cref="PerItemPlanProbeMs"/> actually scales with (measured ~0.61ms per reference, dead
    /// linear across 78/272/847-reference passes). Deliberately separate from
    /// <see cref="PerItemPlanIdsAttempted"/>, which counts only the ids that came back MISSING and were
    /// then fetched from the target: the two differ by orders of magnitude on a healthy database, and a
    /// pass that probes 847 references and finds nothing owed logs zero attempted ids while doing half a
    /// second of store work. #2819 and #2822 both divided probe cost by the attempted-id count and drew a
    /// phantom "140x gap" from it (#2823); this field is the honest denominator.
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
    /// The part of <see cref="PerItemPlanFetchMs"/> that is neither probe, target, nor write — the method's
    /// own bookkeeping (candidate capping, the size estimator, the carry-over set maths). Exists so the
    /// sub-split SUMS to its parent by construction rather than approximately: a residual that has to be
    /// inferred by subtracting printed terms is exactly the ambiguity this whole change exists to remove, and
    /// a large value here is itself the finding (the cost would be in our own code, not in either database).
    /// Clamped at zero for the same stopwatch-skew reason as <see cref="DrainMsFrom"/>.
    /// </summary>
    public long PlanFetchOtherMs =>
        Math.Max(0, PerItemPlanFetchMs - PerItemPlanProbeMs - PerItemPlanTargetMs - PerItemPlanWriteMs);

    /// <summary>Text-fetch twin of <see cref="PlanFetchOtherMs"/>.</summary>
    public long TextFetchOtherMs =>
        Math.Max(0, PerItemTextFetchMs - PerItemTextProbeMs - PerItemTextTargetMs - PerItemTextWriteMs);

    /// <summary>
    /// The item's row-STREAMING time: the driver's blended per-item total minus the phases that are not
    /// streaming (<see cref="PerItemWatermarkMs"/>, <see cref="PerItemOpenMs"/>,
    /// <see cref="PerItemPlanFetchMs"/>, <see cref="PerItemTextFetchMs"/>). Lives here rather than at
    /// the log site so the subtraction has exactly one definition and a test can pin the shipped arithmetic
    /// instead of a copy of it. Clamped at zero: the phases are measured on separate stopwatches, so tiny
    /// skew must never surface as negative drain.
    /// </summary>
    public long DrainMsFrom(long itemSqlMs) =>
        Math.Max(0, itemSqlMs - PerItemOpenMs - PerItemWatermarkMs - PerItemPlanFetchMs - PerItemTextFetchMs);

    /// <summary>
    /// Cumulative text bytes the budgeted read actually materialized for the item just read (#1960),
    /// reset and written alongside <see cref="PerItemTextBudgetExceeded"/>. Read by the host purely
    /// for the bounded-cycle WARNING, so a long catch-up reports how much each cycle shipped rather
    /// than just that it was cut.
    /// </summary>
    public long PerItemTextBytesShipped { get; set; }

    /// <summary>
    /// The watermark-column value of the LAST row the budgeted read kept for the item just read
    /// (#1960) — under oldest-first shipping, the exact boundary the next cycle resumes from. Reset
    /// and written alongside <see cref="PerItemTextBudgetExceeded"/>; null when the read kept no
    /// rows or the boundary row carried no watermark value. Read by the host for the bounded-cycle
    /// WARNING.
    /// </summary>
    public DateTime? PerItemShippedBoundary { get; set; }

    /// <summary>
    /// #9359: a write the Darling store runs on the batch's own connection and transaction, after the rows and every side write and
    /// just before the commit. Set by the Query Store backfill so a slice's state commits with its rows; a fault in it rolls the rows
    /// back. Null for every other caller, where it changes nothing. Typed on the provider-neutral base classes so this project does
    /// not reference the store driver.
    /// </summary>
    public Func<DbConnection, DbTransaction, System.Threading.CancellationToken, System.Threading.Tasks.Task>? StoreTransactionWrite { get; set; }

    /// <summary>
    /// Catch-up signal (#1836): set by a definition whose cutoff computation floored a stale watermark
    /// to the <see cref="WatermarkPolicy"/> horizon, so the host can log the bounded history hole the
    /// clamp deliberately creates. Only query_store clamps, and only the Azure per-database branch
    /// needs this: on the enumeration path the HOST clamps (and logs) before the definition ever sees
    /// the watermark, so the definition's own clamp is a no-op there and this stays false — the same
    /// signal cannot produce a duplicate warning. Written per database, at query build time, so the
    /// host reads it right after building that database's query.
    /// </summary>
    public bool CatchupClampApplied { get; set; }

    /// <summary>
    /// How many of this cycle's store writes stored their rows only on a second attempt (#3099). Set by the
    /// host, never by a definition, like the phase and drain fields above.
    ///
    /// <para>A COUNT rather than a flag because the fan-out paths write once per database or per enumerated
    /// item: "one batch of thirty re-attempted" and "every batch re-attempted" are a momentary blip and a
    /// store in trouble, and a bool cannot tell them apart. Zero — the default, and what an ordinary cycle
    /// leaves it at — is the honest reading of "no write needed a second attempt", not "unmeasured", because
    /// the host increments unconditionally on the one path that can.</para>
    ///
    /// <para>Read once per cycle, after the writes, to compose the collection_log note. The count is what
    /// keeps the re-attempt visible in the store: a write that fails and then succeeds writes a SUCCESS row,
    /// and without this the row is indistinguishable from a write that never faulted at all.</para>
    /// </summary>
    public int StoreWriteReattempts { get; set; }

    /// <summary>
    /// How many of this cycle's Query Store batches stored their raw rows but missed Darling's latest-snapshot
    /// interval table and were queued for replay (#3953). Set by the Darling host only; Lite has no such table and
    /// leaves it at zero. Read once per cycle, after the writes, to compose the collection_log note, for
    /// <see cref="StoreWriteReattempts"/>'s reason: the cycle writes a SUCCESS row, and without the count the miss
    /// would be invisible there.
    /// </summary>
    public int QueryStoreIntervalMisses { get; set; }

    /// <summary>
    /// #8541: databases this cycle's <c>query_store_hints</c> pass skipped because their Query Store is a readable secondary's
    /// (<c>readonly_reason</c> bit 8). Counted per database by the collector's readers and read once per cycle, after the writes,
    /// to compose the collection_log note of a run that captured no database.
    /// </summary>
    public int QueryStoreSecondaryDatabases { get; set; }
}

/// <summary>
/// One database's phase split on the Azure per-database path (#2855): the connect, the open, the drain, and
/// the residual against that database's blended <c>sql:</c> total. Produced only by
/// <see cref="CollectorContext.PerDatabasePhasesFrom"/>, which returns null when the host measured nothing,
/// so a log site cannot print half a split or print one for a path that emits none.
///
/// <para><b>Log-only, and that is a decision rather than an omission.</b> Its server-scoped sibling
/// <c>ServerPhaseCost</c> is persisted, because that split is 1:1 with a <c>collection_log</c> row. This one
/// is N:1 — a run visits every database on the server — so it has no row to land on. #2860 already holds that
/// question open for the per-database FETCH split, and whatever it settles governs this one too: the obstacle
/// is the cardinality, not which phases are being stored. Nothing here reaches the store, and the schema
/// stays at V109 until it is decided.</para>
///
/// <para><paramref name="OtherMs"/> is carried rather than left to the caller so the four printed terms sum
/// to the parent by construction. A large value is itself the finding: it would mean the cost sits between
/// the phases, in our own code, rather than in the target.</para>
/// </summary>
public readonly record struct PerDatabasePhaseSplit(long ConnectMs, long OpenMs, long DrainMs, long OtherMs);
