/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>Why a read was refused: the sentence the caller sees, the seconds to wait, and the counts it names.</summary>
internal sealed record ReadAdmissionRefusal(string Sentence, int RetryAfterSeconds, int Running, int Queued);

/// <summary>What only a host can supply to <see cref="ComposePanelRunner.RunComposedPanelCoreAsync"/> (service and Viewer).</summary>
/// <param name="ResolveServerNames">Resolves the scoped names. The second value is the resolver's refusal, else null.</param>
/// <param name="FindUnregistered">The scoped names no registry row carries. The last argument is called on a lookup fault.</param>
/// <param name="ResolveComposedQuerySeconds">The operator's compose statement timeout, read once per run.</param>
/// <param name="AddDataStartInstants">Adds the data-start sentence and its instants to the answer (web only).</param>
internal sealed record ComposeRunHost(
    Func<NpgsqlDataSource, List<string>?, CancellationToken, ILogger?, Task<(List<string>? Scope, string? Refusal)>> ResolveServerNames,
    Func<NpgsqlDataSource, IReadOnlyList<string>?, CancellationToken, ILogger?, Action?, Task<IReadOnlyList<string>?>> FindUnregistered,
    Func<NpgsqlDataSource, CancellationToken, Task<int>> ResolveComposedQuerySeconds,
    Action<JsonObject, string, DateTime, DateTime, DateTime> AddDataStartInstants);

/// <summary>Where the moved run notes what it did into the host's ambient read scope (the service's <c>ReadScope</c>), which
/// the run cannot name. The service installs its scope at start (a module initializer); a host with none leaves the defaults,
/// which note nothing and log through <see cref="System.Diagnostics.Trace"/> as an unscoped caller always did.</summary>
internal static class ComposeReadNotes
{
    internal static Action<string, string?> NoteSourceSink { get; set; } = static (_, _) => { };
    internal static Action<ReadFallback> NoteSink { get; set; } = static _ => { };
    internal static Action<ReadFallback, string, Exception?> NoteFallbackSink { get; set; } = static (kind, site, ex) =>
        System.Diagnostics.Trace.TraceWarning(ex is null ? $"{site} fell back to raw ({kind})" : $"{site} fell back to raw ({kind}): {ex.GetType().Name}");
    internal static Action<string, Exception?> WarnSink { get; set; } = static (message, ex) =>
        System.Diagnostics.Trace.TraceWarning(ex is null ? message : $"{message}: {ex.GetType().Name}");
    internal static Func<ILogger?> CurrentLoggerSource { get; set; } = static () => null;

    internal static ILogger? CurrentLogger => CurrentLoggerSource();
    internal static void NoteSource(string source, string? reason = null) => NoteSourceSink(source, reason);
    internal static void Note(ReadFallback kind) => NoteSink(kind);
    internal static void NoteFallback(ReadFallback kind, string site, Exception? ex) => NoteFallbackSink(kind, site, ex);
    internal static void Warn(string message, Exception? ex) => WarnSink(message, ex);
}

/// <summary>A silent read fallback a reader noted into the current read scope (#5097).</summary>
internal enum ReadFallback
{
    /// <summary>The gate said the interval table serves, the table read faulted, and raw answered.</summary>
    FallbackRaw,

    /// <summary>The source decision itself (or the connection / transaction it needs) faulted, so raw answered
    /// without a decision. Outranks <see cref="FallbackRaw"/> and <see cref="LedgerUncovered"/> when more than one was
    /// noted in one call.</summary>
    GateFailed,

    /// <summary>The hourly-edges count guard found the hour ledger does not cover the window yet (#4605), so the
    /// route was not taken and raw answered. An expected state, not a fault: it is noted without a log line and shows as
    /// <c>fallback_raw</c> in <c>get_read_latency</c>. Ranks below <see cref="GateFailed"/> and <see cref="FallbackRaw"/>,
    /// which are the bigger facts when noted in the same call.</summary>
    LedgerUncovered,

    /// <summary>The hourly-edges count guard ran over a covered window and found at least one (server, hour) whose ledger count and rollup
    /// count differ (#9883), so the route was not taken and raw answered. It is not a fault and logs nothing: it shows as
    /// <c>fallback_raw</c> in <c>get_read_latency</c>, where it was invisible before. Ranks with <see cref="LedgerUncovered"/>, below
    /// <see cref="GateFailed"/> and <see cref="FallbackRaw"/>.</summary>
    LedgerMismatch,
}

/// <summary>The fixed vocabulary of <see cref="ComposeRunHost.NoteSource"/>.</summary>
internal static class ComposeReadSources
{
    internal const string Raw = "raw";
    internal const string IntervalTable = "interval_table";
    internal const string HourlyEdges = "hourly_edges";

    /// <summary>The Query Store top read served from the hourly summary by interval-start hour (#10929).</summary>
    internal const string HourlySummary = "hourly_summary";
}

    /// <summary>The outcome of <see cref="RunComposedPanelAsync"/>: the <c>{sql, rows, annotations}</c> payload, or an error the
    /// caller maps onto its own surface. <see cref="IsServerError"/> separates a client-correctable error (bad spec, bounded query
    /// failure, HTTP 400) from an internal failure (500). <see cref="Fault"/> (#4283) carries the PostgresException the panel author
    /// cannot act on, so the web endpoint answers it through the same backstop as an uncaught one. <see cref="AuthorSqlState"/>
    /// (#4293) is set only for an author-actionable PostgresException, so the web log can name the SQLSTATE.</summary>
    internal readonly record struct ComposeRunOutcome(JsonObject? Payload, string? Error, bool IsServerError, PostgresException? Fault = null, string? AuthorSqlState = null, bool IsNotFound = false, ReadAdmissionRefusal? Busy = null, string? PayloadText = null)
    {
        /// <summary>#5506 part 3: the panel was refused at admission. The MCP tool answers <c>busy</c>, the web route 429.</summary>
        internal static ComposeRunOutcome Refused(ReadAdmissionRefusal refusal) => new(null, refusal.Sentence, false, null, null, false, refusal);

        /// <summary>W13: the scoped server is not registered and nothing is stored under its name. The MCP tool answers <c>not_found</c>, the web route 404.</summary>
        internal static ComposeRunOutcome NotFound(string error) => new(null, error, false, null, null, true);

        internal static ComposeRunOutcome Ok(JsonObject payload) => new(payload, null, false);

        /// <summary>#5506 part 3 (round 1, C1): a panel answered from the read cache. <see cref="PayloadText"/> is the text the
        /// run that stored it answered, so the caller writes the same bytes; <see cref="Payload"/> is parsed from it for a
        /// caller that reads the object.</summary>
        internal static ComposeRunOutcome FromCache(string payloadText) =>
            new((JsonObject)JsonNode.Parse(payloadText)!, null, false, PayloadText: payloadText);

        internal static ComposeRunOutcome BadRequest(string error) => new(null, error, false);

        internal static ComposeRunOutcome BadRequest(string error, PostgresException fault) => new(null, error, false, fault);

        internal static ComposeRunOutcome AuthorQueryError(string error, string? sqlState) => new(null, error, false, null, sqlState);

        internal static ComposeRunOutcome ServerError(string error) => new(null, error, true);
    }

/// <summary>#6390 S2c: the composed-panel run core, moved out of the service's web endpoints so the Viewer runs panels with
/// the same code. Moved as it was; only what reached the service's own types now comes in through <see cref="ComposeRunHost"/>.</summary>
internal static class ComposePanelRunner
{
    /// <summary>The SQLSTATE of a store <c>temp_file_limit</c> / configuration-limit refusal (53400); <c>ReadOutcomeClassifier</c> in the service shares it.</summary>
    internal const string ConfigurationLimitExceededSqlState = "53400";

    /// <summary>#4283: the SQLSTATEs a panel author can fix by editing the panel: a statement_timeout cancel, a class-22 or
    /// class-42 error other than 42501 (a STORE role problem), or 53400 (#4605, the role's <c>temp_file_limit</c> refusing the
    /// panel's spill). Anything else (28P01, 53300, 57P01, 3D000) is a store fault.</summary>
    internal static bool IsComposeRunAuthorActionable(string? sqlState) =>
        sqlState == "57014"
        || sqlState == ConfigurationLimitExceededSqlState
        || (sqlState is { Length: 5 } && sqlState.StartsWith("22", StringComparison.Ordinal))
        || (sqlState is { Length: 5 } && sqlState.StartsWith("42", StringComparison.Ordinal) && sqlState != "42501");

    /// <summary>What a bucketed panel says when its range is longer than <see cref="ComposeMeasure.MeasuredRowsLongestRange"/> (#13879).</summary>
    internal const string StoredTimeNotice =
        "Over a range this long, a sample counts at the time it was stored. After a collection gap, samples can stand in a later bucket than the one they were measured in.";

    /// <summary>#4605: the text for a read the role's <c>temp_file_limit</c> refused (53400). The store's own wording names a setting
    /// the panel author cannot change, so this names what they can.</summary>
    internal const string TempFileLimitExceededMessage =
        "This panel needed more temporary disk space than a dashboard read may use. Narrow the time window, choose an hourly or daily grain, or add a filter.";

    /// <summary>Seconds the WEB compose path adds to <c>compose_statement_timeout_seconds</c> for the client <c>CommandTimeout</c>, so
    /// the server's 57014 arrives before Npgsql's own timer. The client deadline still fires first when pooled sessions keep an older,
    /// higher <c>statement_timeout</c> after an operator lowers the setting, and on the owner-login fallback, which has no server-side
    /// timeout. Both record Timeout. MCP <c>run_custom_view_panel</c> passes no headroom and answers the same text either way.</summary>
    internal const int ComposeClientDeadlineHeadroomSeconds = 5;

    /// <summary>W13: the plain message for a composed run whose scope names only unregistered servers and whose rows hold no value,
    /// else null. <paramref name="unregistered"/> is <c>ComposeServerScope.FindUnregisteredAsync</c>'s answer. When the registry
    /// lookup itself failed (<paramref name="lookupFailed"/>) that answer is every name, a fallback and not a finding, so the message
    /// is null and the run keeps the old empty answer. The check covers only the run's window, and the text says so.</summary>
    internal static string? UnknownServerMessage(IReadOnlyList<string>? scope, IReadOnlyList<string>? unregistered, JsonNode? rows, bool lookupFailed = false)
    {
        if (lookupFailed) return null;
        if (scope is null || scope.Count == 0 || unregistered is null) return null;
        if (!scope.All(name => unregistered.Contains(name, StringComparer.Ordinal))) return null;
        if (!HoldsNothing(rows)) return null;
        var names = string.Join(", ", scope.Select(n => "'" + LogTextSanitizer.Sanitize(n, 128) + "'"));
        return scope.Count == 1
            ? $"No server named {names} is registered, and nothing is stored under that name in this time range."
            : $"No server named {names} is registered, and nothing is stored under those names in this time range.";
    }

    /// <summary>No row, or only null values: what an aggregate over nothing returns.</summary>
    private static bool HoldsNothing(JsonNode? rows) =>
        rows is not JsonArray array || !array.Any(row => row is JsonObject o && o.Any(property => property.Value is not null));

    /// <summary>The client <c>CommandTimeout</c> for a composed query whose server-side statement_timeout is
    /// <paramref name="serverSeconds"/>, with <paramref name="headroomSeconds"/> of headroom.</summary>
    internal static int ComposeClientDeadlineSeconds(int serverSeconds, int headroomSeconds) => serverSeconds + headroomSeconds;

    /// <summary>The caller-facing text of a composed read cancelled by the statement timeout, whether the server's
    /// 57014 or the client's own timer got there first.</summary>
    internal const string StatementTimeoutText = "Query failed: canceling statement due to statement timeout";

    /// <summary>Raised when Npgsql's client timer fires inside <c>ExecuteReaderAsync</c> or the row <c>ReadAsync</c> loop of an already
    /// open connection. The <see cref="NpgsqlException"/> rides as the inner exception. A stalled query send and a pooled connection
    /// whose peer went away look the same to the driver. A failed open never becomes this (see <see cref="ComposeStoreOpenException"/>).</summary>
    internal sealed class ComposeStatementClientTimeoutException : Exception
    {
        internal ComposeStatementClientTimeoutException(NpgsqlException inner)
            : base(inner.Message, inner)
        {
        }
    }

    /// <summary>Raised when a compose runner cannot open its store connection (pool wait, DNS, TCP connect, TLS or
    /// startup or login exchange). The original exception rides as the inner exception: an
    /// <see cref="NpgsqlException"/>, or the bare <see cref="TimeoutException"/> the driver throws when a first-time
    /// setup wait ends (#5016). No statement ran, so this is never a statement timeout.</summary>
    internal sealed class ComposeStoreOpenException : Exception
    {
        internal ComposeStoreOpenException(Exception inner)
            : base(inner.Message, inner)
        {
        }

        /// <summary>True when the open failed with a driver exception only after the connection <c>Timeout</c> had elapsed
        /// (see <see cref="PostgresOpenTimeout.IsTimedOutByClock"/>), whatever shape the driver wrapped the failure in.</summary>
        internal bool FailedAfterTimeout { get; init; }

        /// <summary>The driver exception this wraps, for classification only (never for answer text).</summary>
        internal Exception Cause => InnerException!;
    }

    /// <summary>Opens a compose runner's store connection, before any statement runs. An <see cref="NpgsqlException"/>
    /// from the open (other than a <see cref="PostgresException"/> the server sent at login), or a bare
    /// <see cref="TimeoutException"/> (the driver's wait for a data source's first-time setup, #5016), is raised as
    /// <see cref="ComposeStoreOpenException"/>. A cancellation propagates unchanged: it is the caller's.</summary>
    internal static async Task<NpgsqlConnection> OpenComposeConnectionAsync(
        NpgsqlDataSource postgres, System.Threading.CancellationToken cancellationToken)
    {
        var timeout = OpenTimeoutOrZero(postgres);
        var started = Stopwatch.StartNew();
        try
        {
            return await OpenComposeConnectionCoreAsync(postgres, cancellationToken);
        }
        catch (ComposeStoreOpenException open)
        {
            /* The shape rules in PostgresOpenTimeout.IsTimedOutOpen miss a timeout that tore the socket down under the driver
               (an aborted read on a loaded runner). Elapsed time covers that without guessing the shape. */
            if (PostgresOpenTimeout.IsTimedOutByClock(open.Cause, started.Elapsed, timeout, cancellationToken.IsCancellationRequested))
            {
                throw new ComposeStoreOpenException(open.Cause) { FailedAfterTimeout = true };
            }

            throw;
        }
    }

    /// <summary>The data source's open <c>Timeout</c>, read before the open so a parse failure cannot replace the open's
    /// own error; zero (the clock rule off) when the string cannot be read.</summary>
    private static TimeSpan OpenTimeoutOrZero(NpgsqlDataSource postgres)
    {
        try
        {
            return TimeSpan.FromSeconds(new NpgsqlConnectionStringBuilder(postgres.ConnectionString).Timeout);
        }
        catch (ArgumentException)
        {
            return TimeSpan.Zero;
        }
    }

    private static async Task<NpgsqlConnection> OpenComposeConnectionCoreAsync(
        NpgsqlDataSource postgres, System.Threading.CancellationToken cancellationToken)
    {
        try
        {
            return await postgres.OpenConnectionAsync(cancellationToken);
        }
        catch (NpgsqlException ex) when (ex is not PostgresException)
        {
            throw new ComposeStoreOpenException(ex);
        }
        catch (TimeoutException ex)
        {
            throw new ComposeStoreOpenException(ex);
        }
    }

    /// <summary>The generic-exception arm of the compose runner. With <paramref name="remapClientTimeout"/> true (web route and MCP
    /// <c>run_custom_view_panel</c>), a client timer that fired during execution (<see cref="ComposeStatementClientTimeoutException"/>)
    /// records Timeout like the server's 57014. With false it stays a server error with the original message. A failed store open
    /// (<see cref="ComposeStoreOpenException"/>) is never a statement timeout: it answers a server error and logs at Error.</summary>
    internal static ComposeRunOutcome FromRunException(Exception ex, bool remapClientTimeout = false)
    {
        if (ex is ComposeStatementClientTimeoutException marker)
        {
            return remapClientTimeout
                ? ComposeRunOutcome.AuthorQueryError(StatementTimeoutText, QueryStoreComposeStamp.StatementTimeoutSqlState)
                : ComposeRunOutcome.ServerError($"Error running query: {marker.InnerException!.Message}");
        }

        if (ex is ComposeStoreOpenException open)
        {
            /* #5016: whether an open timed out is not the driver's one shape (a read timeout, an expired budget, a connect, a
               pool wait, the GSS step's wrapper and a bare TimeoutException all differ), so the chain is walked in one helper. */
            return PostgresOpenTimeout.IsTimedOutOpen(open.InnerException!) || open.FailedAfterTimeout
                ? ComposeRunOutcome.ServerError($"Error running query: could not get a store connection in time: {open.InnerException!.Message}")
                : ComposeRunOutcome.ServerError($"Error running query: could not open a store connection: {open.InnerException!.Message}");
        }

        return ComposeRunOutcome.ServerError($"Error running query: {ex.Message}");
    }

    /// <summary>#4293 round 2 (R2-L1, R2-L2): the compose runner's PostgresException decision, pulled out of the
    /// catch so a test runs it. <see cref="IsComposeRunAuthorActionable"/>'s SQLSTATEs count only at ERROR
    /// severity: a FATAL or PANIC is a connection-level store fault whatever its class (a startup parameter the
    /// server rejects answers FATAL 22023 or 42704, which names the configured setting and its value).</summary>
    internal static ComposeRunOutcome FromPostgresException(PostgresException ex) =>
        ex.SqlState == ConfigurationLimitExceededSqlState && ex.InvariantSeverity is not ("FATAL" or "PANIC")
            ? ComposeRunOutcome.AuthorQueryError(TempFileLimitExceededMessage, ex.SqlState)
            : IsComposeRunAuthorActionable(ex.SqlState) && ex.InvariantSeverity is not ("FATAL" or "PANIC")
                ? ComposeRunOutcome.AuthorQueryError($"Query failed: {ex.MessageText}", ex.SqlState)
                : ComposeRunOutcome.BadRequest($"Query failed: {ex.MessageText}", ex);


    /// <summary>The one answer a scoped caller gets for a scope naming no server it may see: an unknown name, a name outside the grant
    /// and a name the registry cannot resolve all look the same.</summary>
    private static ComposeRunOutcome EmptyScopedAnswer() =>
        ComposeRunOutcome.Ok(new JsonObject { ["sql"] = "", ["rows"] = new JsonArray(), ["annotations"] = new JsonArray() });

    /// <summary>#8941: every key the runner reads at the root of the run spec. The web page and the Viewer send only these.</summary>
    internal static readonly IReadOnlySet<string> RunSpecKeys = new HashSet<string>(StringComparer.Ordinal)
    {
        "panel", "variables", "values", "server", "hours", "windowStart", "windowEnd",
    };

    internal static async Task<ComposeRunOutcome> RunComposedPanelCoreAsync(
        ComposeRunHost host, NpgsqlDataSource postgres, JsonObject body, int clientDeadlineHeadroomSeconds, bool remapClientTimeout, bool includeDataStartFields, System.Threading.CancellationToken cancellationToken,
        ILogger? logger = null, Action<Exception>? onRunException = null, IReadOnlyList<int>? authorizedServerIds = null, DateTime? nowUtc = null,
        int? responseByteBudget = null)
    {
        if (body["panel"] is not JsonObject panel)
        {
            return ComposeRunOutcome.BadRequest("Request body must be a JSON object with a 'panel'.");
        }

        /* #8941: the ROOT of the run spec is strict. A mistyped scope key ("servers" for "server") used to be ignored, so the
           panel ran across the whole fleet and the reply said nothing. Refused here, in the one runner, so the web route, the
           MCP tool and the Viewer all get it. The panel object below stays lenient (a stored definition must keep running). */
        if (ComposeSpec.UnknownKeyError(body, RunSpecKeys, "the run spec") is { } unknownRootKey)
        {
            return ComposeRunOutcome.BadRequest(unknownRootKey);
        }

        /* The run path stays LENIENT about unknown keys — a definition stored before the #2733 write-path
           strictness existed must keep running — but the one mis-shape a lenient parse turns into a
           misdirecting error is named: a DOUBLY-nested spec ({"panel":{"panel":{...}}}) has no 'source' and
           used to fail as "unknown source ''", pointing at the catalog instead of the nesting. No stored
           panel can carry a 'panel' key (the write path has never accepted one that parsed), so this
           misses nothing legitimate. */
        if (panel["panel"] is JsonObject && panel["source"] is null)
        {
            return ComposeRunOutcome.BadRequest(
                "the spec is doubly nested — 'panel' should hold the panel object itself ({\"panel\":{\"source\":...}}), not another {\"panel\":{...}} wrapper.");
        }

        var (variables, variablesError) = ComposeSpec.ParseVariables(body["variables"]);
        if (variablesError is not null)
        {
            return ComposeRunOutcome.BadRequest(variablesError);
        }

        var declaredVariables = variables!.Select(v => v.Name).ToHashSet(StringComparer.Ordinal);
        var (plan, planError) = ComposeSpec.TryParsePanel(panel, declaredVariables);
        if (planError is not null)
        {
            return ComposeRunOutcome.BadRequest(planError);
        }

        var values = ParseRunValues(body["values"]);

        /* Server scope (Erik's Decision 1 fleet axis): the top-level 'server' (a name or array), else the
           $server variable value. Absent / "All" / empty => the WHOLE FLEET (no server predicate); one or
           many names => a bound server_name = ANY filter. */
        var serverScope = ParseServerScope(body, values);

        /* #5633 item 17: a spec that names a server by its display name (or in another case) is placed through the shared
           server-name resolver, the one every other server-scoped tool uses, before anything reads by name. A name matching
           several servers is refused with the resolver's own sentence. */
        var (resolvedScope, scopeRefusal) = await host.ResolveServerNames(postgres, serverScope, cancellationToken, logger);
        if (scopeRefusal is not null)
        {
            /* A scoped caller gets the empty answer an unknown or out-of-scope name gets: a refusal would say that two registrations
               share the name it sent. */
            return authorizedServerIds is null ? ComposeRunOutcome.BadRequest(McpHelpers.ErrorMessageOf(scopeRefusal)) : EmptyScopedAnswer();
        }

        serverScope = resolvedScope;
        if (authorizedServerIds is not null)
        {
            var names = new List<string>();
            await using var command = postgres.CreateCommand(
                "SELECT server_name FROM collect.servers WHERE server_id = ANY($1)");
            command.CommandTimeout = StorageCommandDeadlines.ComposedReadSeconds;
            command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Integer, authorizedServerIds.ToArray());
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                names.Add(reader.GetString(0));
            }

            serverScope = serverScope is { Count: > 0 }
                ? serverScope.Intersect(names, StringComparer.OrdinalIgnoreCase).ToList()
                : names;
            if (serverScope.Count == 0)
            {
                return EmptyScopedAnswer();
            }
        }

        /* The run window (#1606): an explicit absolute pair (windowStart/windowEnd — the zoom/brush and
           historical-analysis path) takes precedence over the relative `hours` (which the frontend keeps
           sending alongside); both-or-neither, start < end, span capped at the same MaxWindowHours ceiling.
           An explicit window is an explicit request, so violations REJECT rather than silently sliding an
           endpoint. NowUtc stays the real wall clock either way — routing and the partial-window notice
           measure age from now, never from a historical window's end. */
        /* The optional nowUtc is a test seam (a live test anchors the whole run at one instant); every caller in the service
           passes nothing, so production reads the real clock exactly as before. */
        var now = nowUtc ?? DateTime.UtcNow;
        DateTime start;
        DateTime end;
        var hasWindowStart = body["windowStart"] is not null;
        var hasWindowEnd = body["windowEnd"] is not null;
        if (hasWindowStart || hasWindowEnd)
        {
            if (!hasWindowStart || !hasWindowEnd)
            {
                return ComposeRunOutcome.BadRequest("windowStart and windowEnd must be provided together.");
            }

            if (!ComposeSpec.TryParseUtcInstant(body["windowStart"], out start) || !ComposeSpec.TryParseUtcInstant(body["windowEnd"], out end))
            {
                return ComposeRunOutcome.BadRequest("windowStart/windowEnd must be ISO-8601 timestamps (UTC; a trailing Z and fractional seconds are fine).");
            }

            /* The future is empty by definition — clamp the end to now for honesty (routing only cares about
               the start's age, so this is presentation, not safety). */
            if (end > now)
            {
                end = now;
            }

            if (start >= end)
            {
                return ComposeRunOutcome.BadRequest("windowStart must be earlier than windowEnd.");
            }

            if ((end - start) > TimeSpan.FromHours(ComposeLimits.MaxWindowHours))
            {
                return ComposeRunOutcome.BadRequest($"the window spans more than the {ComposeLimits.MaxWindowHours / 24}-day ceiling; narrow it.");
            }
        }
        else
        {
            var hours = body["hours"] is JsonValue hoursValue && hoursValue.TryGetValue<int>(out var h) ? h : DefaultComposeHours;
            hours = Math.Clamp(hours, 1, ComposeLimits.MaxWindowHours);
            end = now;
            start = end.AddHours(-hours);
        }

        /* Which rollups exist in THIS store (#1665) gates the source routing below — a plain-PostgreSQL
           store (or a partially-built TimescaleDB one) must route to what it HAS, never onto a missing
           relation. Probed lazily, cached per data source. */
        var (rollups, coverage) = await ComposeStoreAvailability.GetRollupsAsync(postgres, cancellationToken);

        /* #4605: a Query Store panel reads the interval table when its checks pass. Decided here because ComposeCompiler.Compile
           never opens a connection. */
        /* #13096: an hourly rollup row holds an interval's running total, so an interval collected in two hours counts twice. The interval table
           answers instead for as long as it keeps rows, and the rollup answers a range that starts earlier or that the checks refuse. */
        /* A scoped caller reaches every guard below. serverScope holds only servers the grant permits by this point, so the
           guards' refusals and notices, which name the servers they counted, name no server outside the grant. */
        (bool Eligible, DateTime? WideStart, QueryStoreIntervalWide.WideStartBound Bound, string? SettingServer, long? GroupMembers, DateTime? StampThrough, IReadOnlyList<int>? RawServerIds, bool FleetReady, int RawServersShortOfStart, bool LastIntervalMayBeMissing) wideResolution = default;
        var ageRoute = ComposeCompiler.ResolveFactRoute(plan!, now, start, rollups, coverage);
        if (plan!.Measure.SourceTable == "query_store_stats"
            && (!ageRoute.IsCagg || start >= now.AddDays(-QueryStoreIntervalPartitions.WideHorizonDays)))
        {
            try
            {
                wideResolution = ageRoute.IsCagg
                    ? await ResolveQueryStoreWideForRollupRangeAsync(postgres, serverScope, start, end, hasWindowEnd ? end : (DateTime?)null, ageRoute, plan, cancellationToken)
                    : await ResolveQueryStoreWideEligibleAsync(postgres, serverScope, start, end, hasWindowEnd ? end : (DateTime?)null, cancellationToken, plan);
            }
            catch (PostgresException ex)
            {
                /* #13010: the check failed over a window raw holds none of, so it is answered as a failed panel read is. */
                return FromPostgresException(ex);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                onRunException?.Invoke(ex);
                return FromRunException(ex, remapClientTimeout);
            }
        }

        var queryStoreWideEligible = wideResolution.Eligible;
        /* #6115: the servers the gate refused. The panel reads them raw and every other server in scope from the interval table. Null when
           every server passed (today's all-wide text) and when none did (today's all-raw text, Eligible false). */
        var rawServerIds = wideResolution.RawServerIds;

        /* #5582: a wide-table read the daily summary says cannot finish inside the statement timeout is refused here, in
           milliseconds, before any fact row is read. When a rollup answers the range, the panel reads the rollup instead (#13096). Both callers of this runner (the web endpoint and the MCP tool
           run_custom_view_panel) get it, because it lives in the shared body. Fails open: no built day, or a fault in
           the lookup, never refuses. The range passed is the one the wide table is read for. */
        DateTime? stampThrough = null;
        /* #14008: a window that reads the table only for its filter would else read raw, which holds more rows, so the guard never refuses it.
           Where the rollup is the fallback, a refusal costs nothing, so the guard always runs. */
        var guardMayRefuse = ageRoute.IsCagg || QueryStoreIntervalWide.MayReadTable(start, end, ComposeQueryStoreWideMinWindow);
        if (queryStoreWideEligible)
        {
            var countedStart = wideResolution.WideStart is { } wideReadStart && wideReadStart > start ? wideReadStart : start;
            var limit = QueryStoreWideReadGuard.LimitFor(ComposeCompiler.RankedTimeSeriesScansFactRowsTwice(plan!, start, end, wideResolution.GroupMembers, ageRoute));
            /* #5582 part 3: the hours the rollup answers count at ComposeLimits.StampRowWeight, but only when this panel's text really reads
               the rollup. A panel it cannot serve compiles to the wide-table text, and keeping the stamp-through would under-count it. */
            if (wideResolution.StampThrough is not null
                && ComposeCompiler.ReadsStampRollup(plan!, new ComposeRunContext(serverScope, start, end, values, rollups, now, coverage, true, wideResolution.WideStart, QueryStoreStampThrough: wideResolution.StampThrough)))
            {
                stampThrough = wideResolution.StampThrough;
            }

            /* #7285: a panel the compile sends to the fleet rollup (V239) has its stamped hours counted from the fleet table's size. The
               conditions are the compile's own, asked of the same context fields. */
            var readsFleetRollup = stampThrough is not null
                && ComposeCompiler.ReadsFleetRollup(plan!, new ComposeRunContext(serverScope, start, end, values, rollups, now, coverage, true, wideResolution.WideStart, QueryStoreRawServerIds: rawServerIds, QueryStoreFleetReady: wideResolution.FleetReady));

            /* #6115: the guard's wide estimate leaves out the servers read raw (the interval table never reads them), and ADDS the raw half's
               rows, counted from the collection log over the window's own start (the raw half is not clamped to the wide start) at 1.0 each,
               against the same limit. One statement reads both halves under one timeout, so the sum is what must fit. The wide figure is
               exactly what the guard counted before #6115 for those servers, so a split panel is never let through that today's code would
               refuse for the same wide rows; the raw rows can only refuse more. A panel whose every server passes adds nothing and is
               unchanged. A log that cannot answer adds nothing: the guard fails open, as it always has. */
            if (guardMayRefuse && await QueryStoreWideReadGuard.CheckAsync(postgres, serverScope, countedStart, end, logger, StorageCommandDeadlines.ComposedReadSeconds, cancellationToken, limit, stampThrough, rawServerIds, start, readsFleetRollup) is { } tooBig)
            {
                if (!ageRoute.IsCagg)
                {
                    return ComposeRunOutcome.BadRequest(tooBig);
                }

                /* #13096: the rollup still answers a range of this age, so a read the guard refuses goes there. */
                wideResolution = default;
                queryStoreWideEligible = false;
                rawServerIds = null;
                stampThrough = null;
            }
        }

        /* #5525: the scoped names that no registry row carries. The compiler scopes by server_id and keeps matching those names on the
           row's stored server_name, so a scope over a name that was never registered keeps matching what it matched before (a scoped name
           that IS registered means the server the registry holds under it now: see ComposeCompiler.ServerScope). Resolved here, before the hourly-edges snapshot below
           takes its connection, so this lookup never asks the pool for a second one while the snapshot holds the first. */
        var registryLookupFailed = false;
        var unregisteredServers = await host.FindUnregistered(postgres, serverScope, cancellationToken, logger, () => registryLookupFailed = true);

        /* #5811: a raw-route object_name panel reads module names from collect.module_map, which the worker creates at start, and reads
           procedure_stats only from the map's watermark less the refresh slack (ruling C). Where that create failed, the compile keeps the
           window-wide ranking CTE, which needs no map; with no watermark the overlay is the whole window. Asked here, before the
           hourly-edges snapshot takes its connection, and only for a panel that joins modules. A panel whose hourly-edges guard passes
           reads the watermark again inside its snapshot and uses that one; a watermark read earlier is never newer, so this one only
           widens the overlay. */
        var moduleMap = plan!.UsesModuleJoin ? await ProbeModuleMapAsync(postgres, logger, cancellationToken) : (Missing: false, Through: null);

        /* #4605: only a panel the hourly-plus-raw-edges route could serve pays for the count guard. It runs on one
           connection, in a REPEATABLE READ READ ONLY transaction the panel statement shares, so a collector batch that
           commits after the guard cannot add a row the guard never saw. Every other panel opens its own connection
           inside RunComposedQueryAsync, exactly as before. */
        /* #9883: the run's scope decides what an Auto bucket resolves to (hour for a fleet read of 12 hours or more), so the candidate
           here and the compile below are given the same scope and resolve the same bucket. */
        var fleetScope = ComposeSourceRouter.IsFleetScope(serverScope);
        var hourlyEdgesCandidate = ComposeSourceRouter.HourlyRawEdgesCandidate(plan!, now, start, end, rollups, coverage, fleetScope, out var hourlyEdgesRefusal);
        /* The candidate path resolves the compose deadline FIRST, so the run never holds the snapshot's connection while it asks the
           pool for a second one (at the pool's size, every panel would hold one and wait for another). The same value is the panel's
           client deadline and bounds the guard. The other path resolves it inside the try below, as it always has. */
        int? candidateComposedSeconds = null;
        HourlyEdgesSnapshot? hourlyEdgesSnapshot = null;
        if (hourlyEdgesCandidate is not null)
        {
            candidateComposedSeconds = await host.ResolveComposedQuerySeconds(postgres, cancellationToken);
            try
            {
                hourlyEdgesSnapshot = await BeginHourlyEdgesSnapshotAsync(postgres, hourlyEdgesCandidate, serverScope, candidateComposedSeconds.Value, plan!.UsesModuleJoin, cancellationToken, unregisteredServers);
            }
            catch (PostgresException ex)
            {
                /* A login-time server error (53300 too-many-connections, 28P01, 57P01, 3D000) escapes OpenComposeConnectionAsync
                   unwrapped. It is answered as the panel's own failed open is answered in the main try below. */
                return FromPostgresException(ex);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                /* The snapshot's own open failed (ComposeStoreOpenException included): the store is not reachable, which is the same
                   fault, and the same answer, as the panel's own open failing in the try below. Same seam, same outcome. */
                onRunException?.Invoke(ex);
                return FromRunException(ex, remapClientTimeout);
            }
        }

        await using var snapshot = hourlyEdgesSnapshot;

        /* #11583: a procedure_stats panel with an object_name eq or like filter reads the procedure name catalog where the store has it and the name
           index. Asked only for such a panel, on a pooled connection of its own, as the module map probe is. */
        var procedureNameCatalogReady = ComposeCompiler.UsesProcedureNameCatalog(plan!)
            && await ProcedureNameCatalogReadiness.IsReadyAsync(postgres, cancellationToken);

        var runContext = new ComposeRunContext(serverScope, start, end, values, rollups, now, coverage, queryStoreWideEligible, wideResolution.WideStart, HourlyEdges: snapshot?.Verdict, ModuleMapThrough: snapshot?.ModuleMapThrough ?? moduleMap.Through, UnregisteredServers: unregisteredServers, QueryStoreGroupMembers: wideResolution.GroupMembers, QueryStoreStampThrough: stampThrough, ModuleMapMissing: moduleMap.Missing, QueryStoreRawServerIds: rawServerIds, QueryStoreFleetReady: wideResolution.FleetReady, AuthorizedServerIds: authorizedServerIds, ScopeByResolvedIds: true, ProcedureNameCatalogReady: procedureNameCatalogReady);
        var (compiled, compileError) = ComposeCompiler.Compile(plan!, runContext);
        if (compileError is not null)
        {
            return ComposeRunOutcome.BadRequest(compileError);
        }

        /* #10279: a run on the hourly-edges snapshot resolved its scoped names in the snapshot's transaction and the count guard has already
           read them, so the panel statement takes that same array. Every other run resolves on its own connection, in its own transaction,
           inside RunComposedQueryAsync, ahead of the fact statement. */
        if (snapshot?.ResolvedServerIds is { } snapshotServerIds)
        {
            BindServerIds(compiled!, snapshotServerIds);
        }

        /* #5811: a query_stats or procedure_stats panel read raw for its whole window, whose collection log says the read cannot finish
           inside the statement timeout, is refused here in milliseconds instead of after a minute of reading. Decided on the compiled
           route, so a panel the hourly-raw-edges route or a rollup serves is never counted. A panel whose hourly-edges guard did not pass
           holds the snapshot's connection, and the estimate reads there under a savepoint. Fails open, like the Query Store guard above. */
        if (QueryStoreWideReadGuard.RawCollectorFor(plan!.Measure.SourceTable, compiled!.Route) is { } rawCollector
            && await QueryStoreWideReadGuard.CheckRawAsync(postgres, snapshot?.Connection, serverScope, rawCollector, start, end, logger, StorageCommandDeadlines.ComposedReadSeconds, cancellationToken, plan!.Filters,
                /* #9883: a minute series the hourly-raw-edges route would serve at an hour bucket is told so in the refusal. */
                ComposeSourceRouter.HourBucketWouldReadRollup(plan!, now, start, end, rollups, coverage, fleetScope)) is { } rawTooBig)
        {
            return ComposeRunOutcome.BadRequest(rawTooBig);
        }

        var readSource = queryStoreWideEligible ? ComposeReadSources.IntervalTable : snapshot?.Verdict is not null ? ComposeReadSources.HourlyEdges : ComposeReadSources.Raw;
        ComposeReadNotes.NoteSource(readSource, ReadSourceReason(readSource, queryStoreWideEligible && rawServerIds is { Count: > 0 }, hourlyEdgesCandidate is not null, hourlyEdgesRefusal));

        try
        {
            /* Resolved once per RUN, from the store, and deliberately not cached: see
               McpCommandDeadlines.ResolveComposedQuerySecondsAsync (the service's read, reached through host.ResolveComposedQuerySeconds) for why a value captured at host start or
               memoised per data source would be wrong for this particular knob. Threaded rather than
               re-read per query so a panel with annotation overlays pays one read, not one per source —
               which also means every query in ONE run shares one ceiling, matching the role
               statement_timeout they all run under. */
            var composedQuerySeconds = candidateComposedSeconds ?? await host.ResolveComposedQuerySeconds(postgres, cancellationToken);

            var clientSeconds = ComposeClientDeadlineSeconds(composedQuerySeconds, clientDeadlineHeadroomSeconds);
            var listed = snapshot is null && compiled!.TopList is { } topList ? await topList.TryReadAsync(postgres, clientSeconds, cancellationToken) : null;
            var rows = listed?.Rows ?? await RunComposedQueryAsync(postgres, compiled!, clientSeconds, cancellationToken, snapshot?.Connection);
            var defaultTopNCut = plan!.TopNDefaulted && rows.Count > plan.TopN;
            if (defaultTopNCut)
            {
                rows.RemoveAt(rows.Count - 1);
            }

            if (snapshot is not null)
            {
                await snapshot.DisposeAsync();
            }

            /* W13: a scope naming only servers the registry does not know, over rows that hold nothing, is a server that does not exist, and
               a null aggregate row was being returned as if it were an answer. Names that ARE stored (a removed server's history, #5525)
               keep returning their rows, so this fires only when the run found nothing for them. */
            if (authorizedServerIds is null && UnknownServerMessage(serverScope, unregisteredServers, rows, registryLookupFailed) is { } unknownServer)
            {
                return ComposeRunOutcome.NotFound(unknownServer);
            }

            /* Event-annotation overlays (design D5): one bounded, catalog-only event query per requested
               source, on the SAME window + server scope, under the same statement_timeout. Additive —
               {sql, rows} are unchanged; a panel that requests no annotations returns an empty array. */
            /* #10279: the annotation reads and the server-clock read take the ids the panel read just resolved (or took from the snapshot),
               so a run resolves its scoped names once however many annotation sources it carries. */
            var annotations = await RunAnnotationsAsync(postgres, plan!, runContext, clientSeconds, compiled!.ServerIdsParameter?.Value as int[], cancellationToken);
            var payload = new JsonObject { ["sql"] = listed?.Sql ?? compiled!.Sql, ["rows"] = rows, ["annotations"] = annotations };
            if (compiled.BucketSeconds > 0)
            {
                payload["bucket_minutes"] = compiled.BucketSeconds / 60;
            }

            /* #13995: a ranked list of averages, extremes or ratios has no total, so the page draws none. */
            if (plan.Mode == PanelMode.Ranked && !AddsUp(plan.Measure, plan.Aggregate))
            {
                payload["additive"] = false;
            }

            /* Partial window, and says so (#1665): when the route landed on a tier whose retention cannot
               reach the window's start on a retention-active store, tell the caller instead of quietly
               returning a short slice of what they asked for. Additive — absent when the window fits.
               Joined with the row-cap notice (#1687), because the two truncate a panel from OPPOSITE
               ends — retention loses the oldest points, the row cap now drops them too by keeping the
               newest buckets — and a panel can genuinely hit both at once. Showing one and swallowing
               the other would under-report exactly the panel that is worst off. */
            /* #13005: a panel the interval table served compiles with the raw route, so the tier notice would describe a tier that did not answer
               it. Its own sentences say what is missing. */
            var retentionNotice = queryStoreWideEligible
                ? QueryStoreWideNotice(start, wideResolution.WideStart, wideResolution.RawServersShortOfStart, wideResolution.LastIntervalMayBeMissing)
                : ComposeStoreAvailability.BuildRetentionNotice(plan!.Measure.SourceTable, compiled.Route, start, now, rollups, coverage);

            /* The tier notice judges a tier by the store-wide floors, so it is silent for a source with no rollups,
               a store with no TimescaleDB, and one server whose rows start later than the rest. When it is silent,
               ask where this panel's own rows start. A panel the Query Store wide table served has its own sentences above
               and is not asked. */
            ComposeStoreAvailability.DataStartNotice? dataStartNotice = null;
            DateTime? dataStartUtc = null;
            if (retentionNotice is null && !queryStoreWideEligible)
            {
                (dataStartUtc, dataStartNotice) = await ComposeStoreAvailability.FindDataStartAsync(
                    postgres, plan.Measure.SourceTable, compiled.Route, serverScope, start, end, composedQuerySeconds, cancellationToken, logger);
                retentionNotice = dataStartNotice?.Text;
            }

            /* #13018: 0 or no row over a range nobody watched is not an all-clear. After a data-start notice, only the part it says the panel
               covers is judged. A tier notice stands alone. */
            if (retentionNotice is null || dataStartNotice is not null)
            {
                var unwatched = await ComposeStoreAvailability.FindUnwatchedNoticeAsync(
                    postgres, plan!.Measure.SourceTable, HoldsNothing(rows), queryStoreWideEligible || compiled.Route.IsCagg, serverScope, authorizedServerIds,
                    dataStartNotice?.DataStartUtc ?? start, end, composedQuerySeconds, cancellationToken, logger);
                retentionNotice = ComposeStoreAvailability.CombineNotices(retentionNotice, unwatched);
            }

            /* #9883: a fleet time series whose Auto bucket resolved to hour says so, and how to get minute detail. It rides the same
               notice the page, the Viewer and the MCP tool already show, after any partial-window sentence. */
            if (ComposeStoreAvailability.CombineNotices(
                    retentionNotice,
                    compiled.Route.EdgeNotice,
                    ComposeStoreAvailability.BuildRowCapNotice(plan.Mode, rows.Count, rows.Count >= ComposeLimits.HardRowCap ? EarliestBucket(rows) : null),
                    defaultTopNCut ? ComposeStoreAvailability.BuildDefaultTopNNotice(plan.TopN) : null,
                    HoldsNothing(rows) ? null : QueryStoreHourStraddleNotice(plan, compiled.Route),
                    plan.Mode is PanelMode.TimeSeries or PanelMode.RankedTimeSeries && plan.Measure.ReadsByStoredTime(start, end) && !HoldsNothing(rows) ? StoredTimeNotice : null,
                    ComposeSourceRouter.FleetAutoHourNoteFor(plan, (end - start).TotalSeconds, fleetScope)) is string notice)
            {
                payload["notice"] = notice;

                /* #4966: the sentence names its times in UTC, which is what any other reader of this answer (the MCP
                   tool) needs, but the page prints every time in the browser's zone. When the notice is the data-start
                   one, the answer also carries the instants it names, and the sentence, so the page can write it again
                   in its own clock. The tier notice names no instant the page prints, and carries none. */
                if (includeDataStartFields && dataStartNotice is { } found)
                {
                    host.AddDataStartInstants(payload, found.Text, found.DataStartUtc, start, end);
                }
            }

            /* #4689: the interval table served this panel from a start later than the window's, so say where it
               starts and why. Absent when the table did not serve or nothing was cut. */
            if (queryStoreWideEligible && wideResolution.WideStart is DateTime historyStart && historyStart > start)
            {
                payload["query_store_history_starts"] = McpHelpers.FormatEffectiveStart(historyStart);
                payload["query_store_history_note"] = QueryStoreHistoryNote(historyStart, wideResolution.Bound, wideResolution.SettingServer)
                    + (rawServerIds is { Count: > 0 }
                        ? " " + QueryStoreRawServersNote(rawServerIds.Count, wideResolution.RawServersShortOfStart)
                        : string.Empty);
                if (wideResolution.SettingServer is not null)
                {
                    payload["query_store_history_set_by"] = wideResolution.SettingServer;
                }
            }

            /* #6115 review: a split run whose passing servers did not move the wide start has no history note above, so the payload always says on its
               own how many servers were read raw. */
            if (queryStoreWideEligible && rawServerIds is { Count: > 0 })
            {
                payload["query_store_raw_servers_note"] = QueryStoreRawServersNote(rawServerIds.Count, wideResolution.RawServersShortOfStart);
                if (wideResolution.RawServersShortOfStart > 0)
                {
                    payload["query_store_servers_missing_start"] = wideResolution.RawServersShortOfStart;
                }
            }

            /* #13005: the notice says it in words. */
            if (wideResolution.LastIntervalMayBeMissing)
            {
                payload["query_store_last_interval_may_be_missing"] = true;
            }

            /* #7668: the validator's warnings for this panel ride the run's answer, so a panel saved before #7565 (a perfmon counter ending in /sec
               charted as its running total) says so wherever it is run, not only in the reply to a save. The same sentences validate_custom_view and a
               save return, from the same function; the stored definition is untouched. Absent when there are none, so a clean answer keeps its shape. */
            var panelWarnings = new List<string>();
            CustomViewValidation.AddCumulativePerfmonWarnings(panelWarnings, plan, "this panel");
            if (panelWarnings.Count > 0)
            {
                var list = new JsonArray();
                foreach (var warning in panelWarnings)
                {
                    list.Add(warning);
                }

                payload["warnings"] = list;
            }

            /* For the screens only: an MCP reply can lose its oldest rows to the byte budget below, and the first point with them. */
            if (responseByteBudget is null && PartialBucketNote(plan, compiled.Bucket, rows, dataStartUtc > start ? dataStartUtc.Value : start, compiled.Route.CountedToUtc ?? end) is { } partialBucketNote)
            {
                payload["partial_bucket_note"] = partialBucketNote;
            }

            /* #11920: the MCP reply is held to its byte budget, as every other windowed read is. The web page and the Viewer pass no budget and
               keep every row. */
            if (responseByteBudget is int budget)
            {
                ApplyResponseBudget(payload, plan.Mode, budget);
            }

            return ComposeRunOutcome.Ok(payload);
        }
        catch (PostgresException ex)
        {
            /* #4283 review round 1 (M1): 57014 / class 22 / class 42 except 42501 are what a panel author
               can act on — kept as Query failed: {MessageText} under 400, verbatim. Anything else (28P01
               auth failure, 53300 too-many-connections, 57P01 admin shutdown, 3D000 unknown database, ...)
               is a STORE fault the author cannot fix; the real exception rides back on Fault so the WEB
               endpoint (which has the logger) can answer through the same backstop shape #4276 gives an
               uncaught one. outcome.Error/IsServerError stay exactly what they always were either way, so
               run_custom_view_panel's MCP answer does not change.
               #4293 round 2: the decision (including the FATAL/PANIC override) lives in FromPostgresException,
               so a test can run it without a live Postgres round trip. */
            return FromPostgresException(ex);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* Test seam: the outcome keeps only the message, so a test that wants the chain gets it here. */
            onRunException?.Invoke(ex);
            return FromRunException(ex, remapClientTimeout);
        }
    }

    /// <summary>
    /// #11920: cuts <c>rows</c> to fit <paramref name="budgetBytes"/>, counting the whole reply, and sets <c>budget_truncated</c>
    /// and <c>budget_note</c>. A time series keeps its NEWEST rows, other panels their first. The row cap's <c>notice</c> stays.
    /// #11949: <c>annotations</c> count too. Over half the budget, they are cut first, the newest events of each source.
    /// </summary>
    internal static void ApplyResponseBudget(JsonObject payload, PanelMode mode, int budgetBytes)
    {
        if (BudgetBytes(payload) <= budgetBytes)
        {
            return;
        }

        var overlayNote = CutAnnotationsToShare(payload, budgetBytes);
        if (overlayNote is not null)
        {
            payload["budget_truncated"] = true;
            payload["budget_note"] = "TRUNCATED: " + overlayNote;
            if (BudgetBytes(payload) <= budgetBytes)
            {
                return;
            }
        }

        var timeSeries = mode is PanelMode.TimeSeries or PanelMode.RankedTimeSeries;
        const string timeSeriesRemedy = "Narrow the window (a smaller 'hours', or 'windowStart' and 'windowEnd' for the part you need), use a coarser timeBucket, add a filter, or lower topN to see the rest.";
        const string otherRemedy = "Add a filter, set or lower topN, or narrow the window, to see the rest.";
        McpResponseBudget.CapArray(
            payload, "rows", timeSeries ? "newest rows kept, oldest first" : "ranked order", "rows",
            _ => (timeSeries ? timeSeriesRemedy : otherRemedy) + (overlayNote is null ? "" : " " + overlayNote),
            budgetBytes, "budget_truncated", "budget_note", null, keepNewest: timeSeries);

        /* #11964: with 0 or 1 rows CapArray cannot cut (RowsThatFit returns early), so it wrote budget_truncated false and a null note over the
           overlay sentence. The overlays were cut, so the reply says so. When it did cut rows, its note already carries the overlay sentence. */
        if (overlayNote is not null && payload["budget_truncated"]?.GetValue<bool>() != true)
        {
            payload["budget_truncated"] = true;
            payload["budget_note"] = "TRUNCATED: " + overlayNote;
        }
    }

    private static int BudgetBytes(JsonObject payload) =>
        System.Text.Encoding.UTF8.GetByteCount(payload.ToJsonString(McpHelpers.JsonOptions));

    /// <summary>
    /// #11949: cuts <c>annotations</c> so the reply without rows takes at most half of <paramref name="budgetBytes"/>. Every source keeps
    /// its newest <c>k</c> events, the largest <c>k</c> that fits (bisection). Returns the sentence that says so, or null when the
    /// overlays already fit.
    /// </summary>
    private static string? CutAnnotationsToShare(JsonObject payload, int budgetBytes)
    {
        if (payload["annotations"] is not JsonArray overlays || overlays.Count == 0)
        {
            return null;
        }

        var sources = overlays.Select(o => (Node: o as JsonObject, Events: (o as JsonObject)?["events"] as JsonArray)).ToList();
        var totalEvents = sources.Sum(s => s.Events?.Count ?? 0);
        var longest = sources.Max(s => s.Events?.Count ?? 0);
        var share = budgetBytes / 2;

        JsonArray Newest(int k)
        {
            var cut = new JsonArray();
            foreach (var (node, events) in sources)
            {
                if (node is null || events is null)
                {
                    cut.Add(node?.DeepClone());
                    continue;
                }

                var copy = new JsonObject();
                foreach (var (name, value) in node)
                {
                    copy[name] = name == "events"
                        ? new JsonArray(events.Skip(Math.Max(0, events.Count - k)).Select(e => e?.DeepClone()).ToArray())
                        : value?.DeepClone();
                }

                cut.Add(copy);
            }

            return cut;
        }

        int BytesWithNoRows(int k)
        {
            var probe = new JsonObject();
            foreach (var (name, value) in payload)
            {
                probe[name] = name == "rows" ? new JsonArray() : name == "annotations" ? Newest(k) : value?.DeepClone();
            }

            return BudgetBytes(probe);
        }

        if (BytesWithNoRows(longest) <= share)
        {
            return null;
        }

        var low = 0;
        var high = longest - 1;
        while (low < high)
        {
            var mid = (low + high + 1) / 2;
            if (BytesWithNoRows(mid) <= share)
            {
                low = mid;
            }
            else
            {
                high = mid - 1;
            }
        }

        payload["annotations"] = Newest(low);
        var kept = sources.Sum(s => Math.Min(s.Events?.Count ?? 0, low));
        return string.Create(CultureInfo.InvariantCulture,
            $"The annotation overlays were cut to the newest {low:#,0} events per source ({kept:#,0} of {totalEvents:#,0} events kept) to fit the {budgetBytes:#,0}-byte response budget. Ask for fewer annotation sources, or narrow the window, to see the rest.");
    }

    /// <summary>#4605: below this window the wide table's per-server gate round trips cost more than the read they save, so a composed
    /// Query Store panel stays raw while raw holds its start (#13005). Its own constant, not the grid's, because a composed panel may span the whole fleet. It starts
    /// at the grid's measured 12h.</summary>
    internal static readonly TimeSpan ComposeQueryStoreWideMinWindow = QueryStoreIntervalWide.GridWideMinWindow;

    /// <summary>#14008: the same limit for a panel whose filter makes the raw dedupe read its window twice
    /// (<see cref="ComposeCompiler.RestrictsQueryStoreDedupe"/>). For such a panel the interval table is the faster read from an hour on.</summary>
    internal static readonly TimeSpan ComposeQueryStoreFilteredWideMinWindow = TimeSpan.FromHours(1);

    /// <summary>#9960: whether the relation named by <c>$1</c> exists, for the hour ledger guard's sample-count form.</summary>
    internal const string SampleCountViewProbeSql = "SELECT to_regclass($1) IS NOT NULL";

    /// <summary>#4617: named so the MCP read census (<see cref="Darling.Tests.McpReadCommandTimeoutTests"/>)
    /// recognises the <c>NpgsqlCommand(string, connection)</c> construction below as a store read rather
    /// than an unrecognised receiver.</summary>
    internal const string QueryStoreWideSchemaVersionSql = "SELECT COALESCE(MAX(version), 0) FROM darling_schema_version";

    /// <summary>#4617: see <see cref="QueryStoreWideSchemaVersionSql"/>.</summary>
    private const string QueryStoreWideServerIdsSql =
        "SELECT server_id, server_name, is_enabled FROM collect.servers WHERE ($1::text[] IS NULL OR server_name = ANY($1)) ORDER BY server_id";

    /// <summary>
    /// #4605: whether a composed Query Store panel may read <c>collect.query_store_interval_wide</c> (V145) instead of
    /// deduping raw. Every server in scope must pass (null or empty <paramref name="serverScope"/>: every server with rows).
    /// A fault, a schema below V145 or one refusal makes the whole panel raw (#3953). A fault over a window raw holds none of is thrown (#13010).
    /// <para>#13005: <c>RawServersShortOfStart</c> counts the <c>RawServerIds</c> whose raw rows do not reach <paramref name="start"/>.
    /// <c>LastIntervalMayBeMissing</c>: the table serves a server past its literal end, and that end is before the server's applied point.</para>
    /// </summary>
    internal static async Task<(bool Eligible, DateTime? WideStart, QueryStoreIntervalWide.WideStartBound Bound, string? SettingServer, long? GroupMembers, DateTime? StampThrough, IReadOnlyList<int>? RawServerIds, bool FleetReady, int RawServersShortOfStart, bool LastIntervalMayBeMissing)> ResolveQueryStoreWideEligibleAsync(
        NpgsqlDataSource postgres, IReadOnlyList<string>? serverScope, DateTime start, DateTime end,
        DateTime? literalWindowEnd, System.Threading.CancellationToken cancellationToken, PanelPlan? panel = null)
    {
        var minWindow = panel is not null && ComposeCompiler.RestrictsQueryStoreDedupe(panel) ? ComposeQueryStoreFilteredWideMinWindow : ComposeQueryStoreWideMinWindow;
        if (!QueryStoreIntervalWide.MayReadTable(start, end, minWindow))
        {
            return default;
        }

        var wideServers = new List<(int Id, string Name)>();
        try
        {
            await using var connection = await postgres.OpenConnectionAsync(cancellationToken);

            int schemaVersion;
            await using (var probe = new NpgsqlCommand(QueryStoreWideSchemaVersionSql, connection) { CommandTimeout = StorageCommandDeadlines.ComposedReadSeconds })
            {
                schemaVersion = (int)(await probe.ExecuteScalarAsync(cancellationToken))!;
            }

            if (schemaVersion < 145)
            {
                return default;
            }

            /* The checks and the group-member count below see the enabled servers, and a disabled one only while raw holds rows of it in the window. */
            var disabledServers = new List<(int Id, string Name)>();
            await using (var servers = new NpgsqlCommand(QueryStoreWideServerIdsSql, connection) { CommandTimeout = StorageCommandDeadlines.ComposedReadSeconds })
            {
                servers.Parameters.Add(new NpgsqlParameter
                {
                    NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text,
                    Value = serverScope is { Count: > 0 } ? (object)serverScope.ToArray() : DBNull.Value,
                });
                await using var reader = await servers.ExecuteReaderAsync(cancellationToken);
                while (await reader.ReadAsync(cancellationToken))
                {
                    (reader.GetBoolean(2) ? wideServers : disabledServers).Add((reader.GetInt32(0), reader.GetString(1)));
                }
            }

            if (disabledServers.Count > 0)
            {
                var held = await ReadServersWithRawRowsAsync(connection, [.. disabledServers.Select(s => s.Id)], start, end, cancellationToken);
                wideServers.AddRange(disabledServers.Where(s => held.Contains(s.Id)));
            }

            if (wideServers.Count == 0)
            {
                return default;
            }

            /* #4689: every server in scope reads from ONE common start, the latest of the per-server read
               starts, so each is exact from there; Bound and SettingServer are the bound and the server_name (the spelling
               the panel's rows carry) of the server that set it. */
            var wideStart = start;
            var bound = QueryStoreIntervalWide.WideStartBound.Window;
            string? settingServer = null;

            /* The floors are one store-wide answer: the first server to reach that step reads them into this
               cache and the rest reuse them; a check that refuses before that step never reads them.
               #6807: that first arrival also reads the table floor of every server here that reaches the floor step, in one statement,
               not once per server (42 round trips, about 0.75 s a panel, on a store with 42 servers). The gate takes each floor from the
               cache and gives the answer it gave before. This connection is autocommit, so a failed statement takes nothing with it. */
            var storeWide = new QueryStoreIntervalWide.StoreWideInputsCache();
            storeWide.ReadTableFloorsTogether(wideServers.Select(s => s.Id), inTransaction: false);

            /* #6115: the gate decides per server, and a server that fails no longer sends the whole panel to raw: it reads raw, and the
               servers that pass read the interval table (the split). Each server is in exactly one set, so no row is read twice.
               A server with no coverage row AND no Query Store row in the window is neither: it adds no cost to either half, so it
               must not make the fleet read raw (option 1 of the issue). It is classified with the passing servers, because the wide
               half is "every server not read raw", and a server that reads nothing there costs nothing; and it is left out of the
               wide start, because it has no history to bound. A server with no coverage row and rows in the window cannot use the
               interval table, so it reads raw like any refused server. Decided from the two small probes below, never from the gate,
               whose own answer for such a server is always "refuse". */
            var covered = await ReadQueryStoreCoveredServersAsync(connection, cancellationToken);

            /* #13005: a literal end before the applied point keeps a server on raw, whose snapshots as of that end are exact. That holds only
               while raw reaches the window's start. Where it no longer does, the interval table is the only source. */
            var rawReachesStart = literalWindowEnd is not null && QueryStoreIntervalWide.StartIsOlderThanRaw(start)
                ? await ReadServersRawReachesAsync(connection, storeWide, wideServers.Select(s => s.Id).ToArray(), start, cancellationToken)
                : null;
            var rawServers = new List<int>();
            var passed = 0;
            var lastIntervalMayBeMissing = false;
            Exception? decisionError = null;
            foreach (var (serverId, serverName) in wideServers)
            {
                if (!covered.Contains(serverId) && !await QueryStoreServerHasRowsAsync(connection, serverId, start, end, cancellationToken))
                {
                    continue;
                }

                var gateEnd = rawReachesStart is null || rawReachesStart.Contains(serverId) ? literalWindowEnd : null;
                var plan = await QueryStoreIntervalWide.ResolveReadAsync(
                    connection, serverId, start, end, gateEnd, minWindow,
                    StorageCommandDeadlines.ComposedReadSeconds, ComposeReadNotes.CurrentLogger, legacyRows: QueryStoreIntervalWide.LegacyRows.Allow, cancellationToken, storeWide: storeWide);
                if (!plan.UseTable)
                {
                    if (plan.DecisionFailed)
                    {
                        decisionError ??= plan.DecisionError;
                        ComposeReadNotes.Note(ReadFallback.GateFailed);
                    }

                    /* A server whose decision faulted reads raw too: raw is the exact source, and a fault leans toward it, as it always did. */
                    rawServers.Add(serverId);
                    continue;
                }

                /* #13005: a server whose table is proven only from after an old window's end has no row to give. It goes to the raw half, so its
                   start does not become the common start and empty the panel for every other server. */
                if (plan.ReadStart >= end)
                {
                    rawServers.Add(serverId);
                    continue;
                }

                passed++;

                /* #13005: the table keeps an interval's newest snapshot only. One collected again after the end has no row at or before it. */
                lastIntervalMayBeMissing |= gateEnd is null && literalWindowEnd < plan.AppliedThrough;
                if (plan.ReadStart > wideStart)
                {
                    wideStart = plan.ReadStart;
                    bound = plan.StartBound;
                    settingServer = serverName;
                }
            }

            /* No server could read the interval table: the whole panel reads raw, as it did before #6115. */
            if (passed == 0)
            {
                if (decisionError is not null)
                {
                    await QueryStoreIntervalWide.ThrowIfRawHoldsNoneOnConnectionAsync(
                        decisionError, connection, aborted: null, [.. rawServers], end, StorageCommandDeadlines.ComposedReadSeconds, cancellationToken, readsOn: false);
                }

                return default;
            }

            /* A disabled server with no raw row in the window is not gated: the wide side reads what the interval table keeps of it. */
            IReadOnlyList<int>? rawServerIds = rawServers.Count > 0 ? rawServers : null;

            /* #13005: raw answers from the window's start only for the servers it still reaches there. */
            var rawServersShortOfStart = 0;
            if (rawServerIds is not null && QueryStoreIntervalWide.StartIsOlderThanRaw(start))
            {
                rawReachesStart ??= await ReadServersRawReachesAsync(connection, storeWide, [.. rawServers], start, cancellationToken);
                rawServersShortOfStart = rawServers.Count(id => !rawReachesStart.Contains(id));
            }

            /* #5582: for a Query Store RankedTimeSeries panel, the members of its group dimension, on this same connection, so the
               compiler can bound the single-scan base CTE (buckets x members). Null for any other panel, and when unknown. */
            long? groupMembers = panel is null
                ? null
                : await QueryStoreGroupMembers.ResolveAsync(connection, panel, wideServers.Count, StorageCommandDeadlines.ComposedReadSeconds, cancellationToken, ComposeReadNotes.CurrentLogger);

            /* #5582 part 3: where the compose rollup stops answering, on this same connection. Null (today's route) on any fault.
               #14008: under the unfiltered minimum the interval table alone is as fast, and a small store is far slower with the rollup's ledger check. */
            var stampThrough = QueryStoreIntervalWide.MayReadTable(start, end, ComposeQueryStoreWideMinWindow)
                ? await ResolveQueryStoreStampThroughAsync(connection, wideStart, end, schemaVersion, cancellationToken)
                : null;

            return (true, wideStart, bound, settingServer, groupMembers, stampThrough, rawServerIds, schemaVersion >= QueryStoreComposeStamp.FleetRungVersion, rawServersShortOfStart, lastIntervalMayBeMissing);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            await QueryStoreIntervalWide.ThrowIfRawHoldsNoneAsync(
                ex, postgres, wideServers.Count > 0 ? [.. wideServers.Select(s => s.Id)] : null, end, StorageCommandDeadlines.ComposedReadSeconds, cancellationToken);
            ComposeReadNotes.NoteFallback(ReadFallback.GateFailed, "#4605 compose Query Store wide-table eligibility check", ex);
            return default;
        }
    }

    /// <summary>
    /// #13096: <see cref="ResolveQueryStoreWideEligibleAsync"/> for a window whose age alone picks <paramref name="rollup"/>. The table serves only
    /// when every server with rollup rows in the window passes from the window's own start. While raw still reaches the start of a window with a
    /// fixed end, a server that does not pass reads raw (#13438). Anything else, a fault included, is the default, and the rollup answers the panel.
    /// </summary>
    private static async Task<(bool Eligible, DateTime? WideStart, QueryStoreIntervalWide.WideStartBound Bound, string? SettingServer, long? GroupMembers, DateTime? StampThrough, IReadOnlyList<int>? RawServerIds, bool FleetReady, int RawServersShortOfStart, bool LastIntervalMayBeMissing)> ResolveQueryStoreWideForRollupRangeAsync(
        NpgsqlDataSource postgres, IReadOnlyList<string>? serverScope, DateTime start, DateTime end,
        DateTime? literalWindowEnd, ComposeRoute rollup, PanelPlan plan, System.Threading.CancellationToken cancellationToken)
    {
        try
        {
            await using var connection = await postgres.OpenConnectionAsync(cancellationToken);

            int schemaVersion;
            await using (var probe = new NpgsqlCommand(QueryStoreWideSchemaVersionSql, connection) { CommandTimeout = StorageCommandDeadlines.ComposedReadSeconds })
            {
                schemaVersion = (int)(await probe.ExecuteScalarAsync(cancellationToken))!;
            }

            if (schemaVersion < 145)
            {
                return default;
            }

            /* A disabled server's history is in the rollup too, so it is checked like the others. */
            var ids = new List<int>();
            var names = new HashSet<string>(StringComparer.Ordinal);
            await using (var servers = new NpgsqlCommand(QueryStoreWideServerIdsSql, connection) { CommandTimeout = StorageCommandDeadlines.ComposedReadSeconds })
            {
                servers.Parameters.Add(new NpgsqlParameter
                {
                    NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text,
                    Value = serverScope is { Count: > 0 } ? (object)serverScope.ToArray() : DBNull.Value,
                });
                await using var reader = await servers.ExecuteReaderAsync(cancellationToken);
                while (await reader.ReadAsync(cancellationToken))
                {
                    ids.Add(reader.GetInt32(0));
                    names.Add(reader.GetString(1));
                }
            }

            /* The interval table finds a server's name in the registry. Only the rollup matches a name the registry does not hold (#5525). */
            if (serverScope is { Count: > 0 } && !serverScope.All(names.Contains))
            {
                return default;
            }

            var held = new List<int>();
            var heldSql = QueryStoreServersInRollupSql(rollup);
            await using (var command = new NpgsqlCommand(heldSql, connection) { CommandTimeout = StorageCommandDeadlines.ComposedReadSeconds })
            {
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Integer, Value = ids.ToArray() });
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(start, DateTimeKind.Unspecified) });
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(end, DateTimeKind.Unspecified) });
                await using var reader = await command.ExecuteReaderAsync(cancellationToken);
                while (await reader.ReadAsync(cancellationToken))
                {
                    held.Add(reader.GetInt32(0));
                }
            }

            if (held.Count == 0)
            {
                return default;
            }

            var storeWide = new QueryStoreIntervalWide.StoreWideInputsCache();
            storeWide.ReadTableFloorsTogether(held, inTransaction: false);
            var lastIntervalMayBeMissing = false;
            var rawReachesStart = literalWindowEnd is null ? [] : await ReadServersRawReachesAsync(connection, storeWide, [.. held], start, cancellationToken);
            var rawServers = new List<int>();
            foreach (var serverId in held)
            {
                /* The literal end sends a server to raw, so it is passed only where raw is a source. The minimum window would too, and is not. */
                var gateEnd = rawReachesStart.Contains(serverId) ? literalWindowEnd : null;
                var read = await QueryStoreIntervalWide.ResolveReadAsync(
                    connection, serverId, start, end, gateEnd, TimeSpan.Zero,
                    StorageCommandDeadlines.ComposedReadSeconds, ComposeReadNotes.CurrentLogger, legacyRows: QueryStoreIntervalWide.LegacyRows.Allow, cancellationToken, storeWide: storeWide);
                if (!read.UseTable || read.ReadStart > start)
                {
                    if (read.DecisionFailed)
                    {
                        ComposeReadNotes.Note(ReadFallback.GateFailed);
                    }

                    if (gateEnd is null)
                    {
                        return default;
                    }

                    rawServers.Add(serverId);
                    continue;
                }

                lastIntervalMayBeMissing |= gateEnd is null && literalWindowEnd < read.AppliedThrough;
            }

            var groupMembers = await QueryStoreGroupMembers.ResolveAsync(connection, plan, held.Count, StorageCommandDeadlines.ComposedReadSeconds, cancellationToken, ComposeReadNotes.CurrentLogger);
            var stampThrough = await ResolveQueryStoreStampThroughAsync(connection, start, end, schemaVersion, cancellationToken);
            return (true, start, QueryStoreIntervalWide.WideStartBound.Window, null, groupMembers, stampThrough, rawServers.Count > 0 ? rawServers : null, schemaVersion >= QueryStoreComposeStamp.FleetRungVersion, 0, lastIntervalMayBeMissing);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            ComposeReadNotes.Note(ReadFallback.GateFailed);
            ComposeReadNotes.Warn("#13096 the Query Store interval table check failed, so the panel reads the hourly rollup", ex);
            return default;
        }
    }

    /// <summary>#13096: which of the servers $1 have a row in <paramref name="rollup"/> over the window [$2, $3), the bounds the panel puts on it.
    /// One index probe per server that stops at its first row.</summary>
    private static string QueryStoreServersInRollupSql(ComposeRoute rollup) => $"""
        SELECT s.server_id
        FROM unnest($1::integer[]) AS s(server_id)
        CROSS JOIN LATERAL (
            SELECT 1
            FROM {rollup.CaggFromClause ?? $"{PgSchemaGenerator.CollectSchema}.{rollup.CaggRelation} AS {ComposeRoute.FactAlias}"}
            WHERE {ComposeRoute.FactAlias}.server_id = s.server_id
            AND   {ComposeRoute.FactAlias}.{ComposeRoute.CaggTimeColumn} >= $2
            AND   {ComposeRoute.FactAlias}.{ComposeRoute.CaggTimeColumn} < $3
            LIMIT 1
        ) AS held
        """;

    /// <summary>The words of <see cref="QueryStoreHourStraddleNotice"/>.</summary>
    internal const string QueryStoreHourStraddleText =
        "In this range, a Query Store interval that was collected across an hour boundary counts in both hours, so totals can be too high and averages can be off.";

    /// <summary>The words of <see cref="QueryStoreHourStraddleNotice"/> for the day-grain daily (#13438).</summary>
    internal const string QueryStoreDayStraddleText =
        "In this range, a Query Store interval that was collected across midnight UTC counts in both days, so totals can be too high and averages can be off.";

    /// <summary>#13096: what a Query Store panel says when a rollup answered it, or null. The day-grain daily keeps an interval once a day, so one
    /// over midnight counts on both days. A repeated running total changes no minimum or maximum.</summary>
    private static string? QueryStoreHourStraddleNotice(PanelPlan plan, ComposeRoute route)
    {
        static bool Repeats(ComposeAggregate aggregate) => aggregate is not (ComposeAggregate.Min or ComposeAggregate.Max);
        return route.IsCagg
            && plan.Measure.SourceTable == "query_store_stats"
            && (Repeats(plan.Aggregate) || (plan.Overlay is { } overlay && Repeats(overlay.Aggregate)))
                ? route.CaggRelation == TimescaleSupport.QueryStoreStatsDayGrainDailyView ? QueryStoreDayStraddleText : QueryStoreHourStraddleText
                : null;
    }

    /// <summary>#6115: the servers with a coverage row for the interval table. $1 none.</summary>
    internal const string QueryStoreCoveredServersSql = "SELECT server_id FROM collect.query_store_interval_wide_coverage";

    /// <summary>#6115: whether a server holds any raw Query Store row in the window ($1 server, $2 start, $3 end). One index probe on
    /// (server_id, collection_time), and it stops at the first row.</summary>
    internal const string QueryStoreServerHasRowsSql =
        "SELECT EXISTS (SELECT 1 FROM collect.query_store_stats WHERE server_id = $1 AND collection_time >= $2 AND collection_time <= $3)";

    /// <summary>#14008: which of the servers $1 hold a raw Query Store row in the window ($2 start, $3 end). One index probe per server that stops
    /// at its first row.</summary>
    internal const string QueryStoreServersWithRowsSql = """
        SELECT s.server_id
        FROM unnest($1::integer[]) AS s(server_id)
        CROSS JOIN LATERAL (
            SELECT 1
            FROM collect.query_store_stats AS q
            WHERE q.server_id = s.server_id AND q.collection_time >= $2 AND q.collection_time <= $3
            LIMIT 1
        ) AS held
        """;

    /// <summary>#13005: which of the servers $1 hold a raw Query Store row at or before the window's start $2. One index probe per server that
    /// stops at its first row. Read only on a store with no chunk floor.</summary>
    internal const string QueryStoreRawReachesStartSql = """
        SELECT s.server_id
        FROM unnest($1::integer[]) AS s(server_id)
        CROSS JOIN LATERAL (
            SELECT 1
            FROM collect.query_store_stats AS q
            WHERE q.server_id = s.server_id AND q.collection_time <= $2
            LIMIT 1
        ) AS held
        """;

    private const string HasTimescaleChunksSql = "SELECT to_regclass('timescaledb_information.chunks') IS NOT NULL";

    /// <summary>#13005: the servers whose raw rows still reach <paramref name="start"/>. Raw's oldest chunk answers for every server, and is left in
    /// <paramref name="storeWide"/> for the gate. Where raw is not a hypertable, each server's own rows do.</summary>
    private static async Task<HashSet<int>> ReadServersRawReachesAsync(
        NpgsqlConnection connection, QueryStoreIntervalWide.StoreWideInputsCache storeWide, int[] serverIds, DateTime start, System.Threading.CancellationToken cancellationToken)
    {
        if (storeWide.Value?.RawFloor is DateTime known)
        {
            return known <= start ? [.. serverIds] : [];
        }

        await using (var chunks = new NpgsqlCommand(HasTimescaleChunksSql, connection) { CommandTimeout = StorageCommandDeadlines.ComposedReadSeconds })
        {
            if (await chunks.ExecuteScalarAsync(cancellationToken) is true)
            {
                await using var floor = new NpgsqlCommand(QueryStoreIntervalWide.RawChunkFloorSql, connection) { CommandTimeout = StorageCommandDeadlines.ComposedReadSeconds };
                var rawFloor = await floor.ExecuteScalarAsync(cancellationToken) as DateTime?;
                storeWide.Value = new QueryStoreIntervalWide.StoreWideInputs(rawFloor);
                if (rawFloor is DateTime oldest)
                {
                    return oldest <= start ? [.. serverIds] : [];
                }
            }
        }

        var reached = new HashSet<int>();
        await using var command = new NpgsqlCommand(QueryStoreRawReachesStartSql, connection) { CommandTimeout = StorageCommandDeadlines.ComposedReadSeconds };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Integer, Value = serverIds });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(start, DateTimeKind.Unspecified) });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            reached.Add(reader.GetInt32(0));
        }

        return reached;
    }

    private static async Task<HashSet<int>> ReadQueryStoreCoveredServersAsync(NpgsqlConnection connection, System.Threading.CancellationToken cancellationToken)
    {
        var covered = new HashSet<int>();
        await using var command = new NpgsqlCommand(QueryStoreCoveredServersSql, connection) { CommandTimeout = StorageCommandDeadlines.ComposedReadSeconds };
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            covered.Add(reader.GetInt32(0));
        }

        return covered;
    }

    private static async Task<HashSet<int>> ReadServersWithRawRowsAsync(
        NpgsqlConnection connection, int[] serverIds, DateTime start, DateTime end, System.Threading.CancellationToken cancellationToken)
    {
        var held = new HashSet<int>();
        await using var command = new NpgsqlCommand(QueryStoreServersWithRowsSql, connection) { CommandTimeout = StorageCommandDeadlines.ComposedReadSeconds };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Integer, Value = serverIds });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(start, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(end, DateTimeKind.Unspecified) });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            held.Add(reader.GetInt32(0));
        }

        return held;
    }

    private static async Task<bool> QueryStoreServerHasRowsAsync(
        NpgsqlConnection connection, int serverId, DateTime start, DateTime end, System.Threading.CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(QueryStoreServerHasRowsSql, connection) { CommandTimeout = StorageCommandDeadlines.ComposedReadSeconds };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Integer, Value = serverId });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(start, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(end, DateTimeKind.Unspecified) });
        return (bool)(await command.ExecuteScalarAsync(cancellationToken))!;
    }

    /// <summary>
    /// #5582: the first hour from <c>date_trunc('hour', wideStart)</c> missing from <c>query_store_compose_stamp_hours</c>
    /// (rollup V173), capped at <paramref name="end"/> so the rollup arm never reads rows the outer WHERE drops.
    /// A stale pair (<c>built_seq IS DISTINCT FROM late_seq</c>) does not end the rollup: the stale arm reads it (#7762).
    /// Null means no rollup: schema below V173, first hour already unusable, or a lookup fault.
    /// </summary>
    internal static async Task<DateTime?> ResolveQueryStoreStampThroughAsync(
        NpgsqlConnection connection, DateTime wideStart, DateTime end, int schemaVersion, System.Threading.CancellationToken cancellationToken)
    {
        if (schemaVersion < QueryStoreComposeStamp.RungVersion || end <= wideStart)
        {
            return null;
        }

        try
        {
            await using var lookup = new NpgsqlCommand(QueryStoreStampThroughSql, connection) { CommandTimeout = StorageCommandDeadlines.ComposedReadSeconds };
            lookup.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(wideStart, DateTimeKind.Unspecified) });
            lookup.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(end, DateTimeKind.Unspecified) });
            var found = await lookup.ExecuteScalarAsync(cancellationToken);
            /* The series stops at the hour of the window end, so a found hour is never after the end, and it is never before the hour
               of wideStart: the one test against wideStart covers "the very first hour is already unusable". */
            var through = found is DateTime unusable ? unusable : end;
            return through <= wideStart ? null : DateTime.SpecifyKind(through, DateTimeKind.Unspecified);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            ComposeReadNotes.NoteFallback(ReadFallback.GateFailed, "#5582 compose rollup stamp-through lookup", ex);
            return null;
        }
    }

    /// <summary>#5582 part 3: see <see cref="ResolveQueryStoreStampThroughAsync"/>. $1 wide start, $2 window end. (#7762: the lookup no longer takes the servers in scope,
    /// because the stale pairs are the statement's stale arm's, not this lookup's.)</summary>
    internal const string QueryStoreStampThroughSql = """
        SELECT MIN(g.hour)
        FROM generate_series(date_trunc('hour', $1::timestamp), date_trunc('hour', $2::timestamp), interval '1 hour') AS g(hour)
        WHERE NOT EXISTS (SELECT 1 FROM collect.query_store_compose_stamp_hours h WHERE h.hour = g.hour)
        """;

    /// <summary>#4689: the note a Compose Query Store panel carries when the interval table served it from a
    /// start later than the window's. Same wording as the MCP top-queries table route, and #4966 the same text for
    /// the start: the one <c>query_store_history_starts</c> prints beside it, UTC with the Z.</summary>
    internal static string QueryStoreHistoryNote(DateTime historyStart, QueryStoreIntervalWide.WideStartBound bound, string? settingServer = null) =>
        QueryStoreIntervalWide.HistoryNote(McpHelpers.FormatEffectiveStart(historyStart), bound, manyServers: true, settingServer);

    /// <summary>#13005: what a split panel says about the servers it read raw: how many raw answered from the window's start, and how many it
    /// could not, because raw no longer reaches that start for them.</summary>
    internal static string QueryStoreRawServersNote(int rawServers, int shortOfStart)
    {
        var covered = rawServers - shortOfStart;
        var read = covered == 0
            ? null
            : covered == 1
                ? "1 server whose interval table could not serve the window was read from the raw tables, from the window's own start (#6115)."
                : $"{covered} servers whose interval table could not serve the window were read from the raw tables, from the window's own start (#6115).";
        return ComposeStoreAvailability.CombineNotices(read, QueryStoreMissingStartNote(shortOfStart)) ?? string.Empty;
    }

    private static string? QueryStoreMissingStartNote(int servers) => servers switch
    {
        0 => null,
        1 => "For 1 server the interval table could not serve this window and the raw tables do not reach back to its start, so that server's figures can be missing or incomplete.",
        _ => $"For {servers} servers the interval table could not serve this window and the raw tables do not reach back to its start, so those servers' figures can be missing or incomplete.",
    };

    /// <summary>#13005: the notice of a panel the interval table served, or null when nothing of the window is missing. The page and the Viewer
    /// show the notice, not the <c>query_store_*</c> fields. It names no instant, because the page prints times in the browser's zone.</summary>
    private static string? QueryStoreWideNotice(DateTime start, DateTime? wideStart, int rawServersShortOfStart, bool lastIntervalMayBeMissing) =>
        ComposeStoreAvailability.CombineNotices(
            wideStart > start
                ? "partial window: the Query Store history this panel reads starts after the window does, so older points are not included."
                : null,
            QueryStoreMissingStartNote(rawServersShortOfStart),
            lastIntervalMayBeMissing
                ? "A Query Store interval that was still being collected at the end of this window is not counted, so the last interval can be missing."
                : null);

    /// <summary>Default compose-run window (hours) when the request omits one.</summary>
    internal const int DefaultComposeHours = 24;

    /* The absolute-instant parser lives in ComposeSpec.TryParseUtcInstant (#2735): the run path's
       windowStart/windowEnd and a stored cell range's windowStart/windowEnd are the SAME vocabulary, so
       they share one parser and can never drift on what "a timestamp" means. */

    /// <summary>Resolves the run's server scope (Erik's Decision 1): the top-level <c>server</c> (a name or an
    /// array of names), else the <c>$server</c> variable value. Absent / "All" / empty ⇒ null (the whole fleet,
    /// no server predicate); one or many names ⇒ that list, which the compiler binds as a
    /// <c>server_name = ANY($n)</c> text[] parameter — never resolved to ids or interpolated.</summary>
    private static List<string>? ParseServerScope(JsonObject body, Dictionary<string, string?> values)
    {
        var names = new List<string>();

        switch (body["server"])
        {
            case JsonArray array:
                foreach (var item in array)
                {
                    if (item is JsonValue v && v.TryGetValue<string>(out var s))
                    {
                        AddServer(names, s);
                    }
                }

                break;
            case JsonValue value when value.TryGetValue<string>(out var single):
                AddServer(names, single);
                break;
            default:
                if (values.TryGetValue(ComposeVariable.ServerDimension, out var fromVariable))
                {
                    AddServer(names, fromVariable);
                }

                break;
        }

        return names.Count == 0 ? null : names;
    }

    /// <summary>#8323: the server scope a run of <paramref name="body"/> reads, by the run's own rule
    /// (<see cref="ParseServerScope"/> over the body's <c>server</c> and bound <c>values</c>): null for the whole fleet, else the
    /// named servers. For a caller that describes the run rather than runs it, such as the statement-timeout answer.</summary>
    internal static IReadOnlyList<string>? ServerScopeOf(JsonObject body) =>
        ParseServerScope(body, ParseRunValues(body["values"]));

    /// <summary>Adds a server name to the scope, treating null/empty and the literal "All" as "no scope" (fleet).</summary>
    private static void AddServer(List<string> names, string? name)
    {
        if (!string.IsNullOrEmpty(name) && !string.Equals(name, "All", StringComparison.OrdinalIgnoreCase))
        {
            names.Add(name);
        }
    }

    /// <summary>Parses the run's resolved variable values (<c>{name: scalar}</c>) into the string map the
    /// compiler binds $var filters from. A non-scalar value maps to null (an unresolved variable).</summary>
    private static Dictionary<string, string?> ParseRunValues(JsonNode? node)
    {
        var values = new Dictionary<string, string?>(StringComparer.Ordinal);
        if (node is JsonObject obj)
        {
            foreach (var kvp in obj)
            {
                values[kvp.Key] = kvp.Value is JsonValue value
                    ? (value.TryGetValue<string>(out var s) ? s : value.ToString())
                    : null;
            }
        }

        return values;
    }

    /// <summary>#4605: the most the count guard's server-side <c>statement_timeout</c> may be, in seconds. The guard runs under
    /// <c>min(this, the compose deadline)</c>, so a lower operator deadline is never exceeded by the guard.</summary>
    internal const int HourlyEdgesGuardMaxSeconds = 15;

    /// <summary>#4605: how far the guard's client-side deadline sits above its server-side <c>statement_timeout</c>, so the
    /// server's cancel wins the race.</summary>
    internal const int HourlyEdgesGuardClientHeadroomSeconds = 5;

    /// <summary>#4605: the guard's server-side deadline, in whole seconds: <c>min(15, composedSeconds)</c>, and never below one.</summary>
    internal static int HourlyEdgesGuardSeconds(int composedSeconds) => Math.Max(1, Math.Min(HourlyEdgesGuardMaxSeconds, composedSeconds));

    /// <summary>#4605: the snapshot's isolation is set by <c>BeginTransactionAsync</c>; this makes it read only, before any query runs.</summary>
    private const string HourlyEdgesReadOnlySql = "SET TRANSACTION READ ONLY";

    /// <summary>#4605: a savepoint so a guard fault (a 15 s timeout cancels the statement and aborts the transaction) can be
    /// undone and the panel statement still run on the same connection and snapshot.</summary>
    private const string HourlyEdgesSavepointSql = "SAVEPOINT hourly_edges_guard";

    /// <summary>#4605: undoes a failed guard, and with it the guard's <c>SET LOCAL</c>.</summary>
    private const string HourlyEdgesRollbackToSavepointSql = "ROLLBACK TO SAVEPOINT hourly_edges_guard";

    /// <summary>#4605: the guard's own, shorter server-side deadline, in force for the guard statement only. SET takes no bound
    /// parameter, so the text is built from an integer count of seconds and nothing else.</summary>
    internal static string HourlyEdgesGuardTimeoutSql(int guardSeconds) =>
        string.Create(CultureInfo.InvariantCulture, $"SET LOCAL statement_timeout = '{guardSeconds}s'");

    /// <summary>#4605: a savepoint around the module map watermark read, so a fault in that read (the map's state table missing, say)
    /// is undone and the panel statement still runs on the same connection and snapshot.</summary>
    private const string HourlyEdgesModuleMapSavepointSql = "SAVEPOINT hourly_edges_module_map";

    /// <summary>#5811: whether <c>collect.module_map</c> exists, as a catalog lookup.</summary>
    internal const string ModuleMapExistsSql = "SELECT to_regclass('collect.module_map') IS NOT NULL";

    /// <summary>
    /// #5811: whether <c>collect.module_map</c> is missing, so a raw-route module join compiles the window-wide ranking CTE that needs
    /// no map, else the map's watermark (<see cref="DarlingModuleMap.ReadWatermarkAsync"/>, null when none or its read fails), which
    /// bounds the module CTE's procedure_stats overlay. A faulted lookup answers missing: the old CTE is slower but runs anywhere.
    /// </summary>
    private static async Task<(bool Missing, DateTime? Through)> ProbeModuleMapAsync(NpgsqlDataSource postgres, ILogger? logger, CancellationToken cancellationToken)
    {
        try
        {
            await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
            await using var command = new NpgsqlCommand(ModuleMapExistsSql, connection) { CommandTimeout = StorageCommandDeadlines.ComposedReadSeconds };
            if (await command.ExecuteScalarAsync(cancellationToken) is not true)
            {
                return (true, null);
            }

            return (false, await DarlingModuleMap.ReadWatermarkAsync(connection, cancellationToken));
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogDebug(ex, "The #5811 module map lookup failed; the panel ranks procedure_stats over its window instead.");
            return (true, null);
        }
    }

    /// <summary>#4605: undoes the watermark read's savepoint, whether the read succeeded or failed.</summary>
    private const string HourlyEdgesModuleMapRollbackSql = "ROLLBACK TO SAVEPOINT hourly_edges_module_map";

    /// <summary>#4605: puts the role's <c>statement_timeout</c> (the compose deadline) back for the panel statement. <c>DEFAULT</c> is
    /// the value the session started with, which for the compose role is the operator's configured deadline, so the panel
    /// keeps exactly the timeout it has today. Still <c>LOCAL</c>, so nothing outlives the transaction.</summary>
    private const string HourlyEdgesRestoreTimeoutSql = "SET LOCAL statement_timeout = DEFAULT";

    /// <summary>#4605: the connection and the open REPEATABLE READ READ ONLY transaction one hourly-edges panel run shares between
    /// its count guard and its panel statement, plus the guard's verdict (null when the guard did not pass). Disposing it ends
    /// the transaction, which only read, and returns the connection.</summary>
    private sealed class HourlyEdgesSnapshot : IAsyncDisposable
    {
        private readonly NpgsqlTransaction _transaction;
        private bool _disposed;

        public HourlyEdgesSnapshot(NpgsqlConnection connection, NpgsqlTransaction transaction, ComposeHourlyEdgesVerdict? verdict, DateTime? moduleMapThrough = null,
            IReadOnlyList<int>? resolvedServerIds = null)
        {
            Connection = connection;
            _transaction = transaction;
            Verdict = verdict;
            ModuleMapThrough = moduleMapThrough;
            ResolvedServerIds = resolvedServerIds;
        }

        public NpgsqlConnection Connection { get; }

        /// <summary>#10279: the registry ids of the run's scoped names, resolved once in this transaction before the guard. The guard and the
        /// panel statement bind this one array, so the guard counts exactly the rows the read takes. Null for a fleet scope.</summary>
        public IReadOnlyList<int>? ResolvedServerIds { get; }

        public ComposeHourlyEdgesVerdict? Verdict { get; }

        /// <summary>The module map's watermark, read in this snapshot, or null when the panel does not join modules, the
        /// guard did not pass, or the map has no watermark.</summary>
        public DateTime? ModuleMapThrough { get; }

        public async ValueTask DisposeAsync()
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;
            await _transaction.DisposeAsync();
            await Connection.DisposeAsync();
        }
    }

    /// <summary>The <see cref="Exception.Data"/> key marking a guard rollback fault that was already logged.</summary>
    private const string HourlyEdgesLoggedKey = "pm.hourly-edges.logged";

    /// <summary>Notes a fault that abandoned the snapshot start. A guard rollback fault was already logged by the verdict path, so
    /// it is only noted; any other fault is noted and logged.</summary>
    internal static void NoteHourlyEdgesSnapshotStartFault(Exception ex)
    {
        if (ex.Data.Contains(HourlyEdgesLoggedKey))
        {
            ComposeReadNotes.Note(ReadFallback.GateFailed);
        }
        else
        {
            ComposeReadNotes.NoteFallback(ReadFallback.GateFailed, "#4605 compose hourly-edges snapshot start", ex);
        }
    }

    /// <summary>Opens the run's connection, begins the snapshot transaction and runs the count guard in it. A failed OPEN throws
    /// <see cref="ComposeStoreOpenException"/>. A fault after the open returns null and the panel reads raw on a fresh connection. A
    /// guard fault undone cleanly returns a snapshot with a null verdict, also raw. A cancellation propagates. When the panel joins
    /// modules and the guard passed, the module map's watermark is read in the same transaction, so both see one snapshot.</summary>
    private static async Task<HourlyEdgesSnapshot?> BeginHourlyEdgesSnapshotAsync(
        NpgsqlDataSource postgres, ComposeHourlyEdgesCandidate candidate, IReadOnlyList<string>? serverScope, int composedSeconds,
        bool readModuleMapWatermark, System.Threading.CancellationToken cancellationToken, IReadOnlyList<string>? unregisteredServers = null)
    {
        /* The open is outside the try on purpose: a store that cannot be reached throws ComposeStoreOpenException to the caller, who
           answers it the way it answers the panel's own failed open. Opening again here would cost a second open timeout. */
        var connection = await OpenComposeConnectionAsync(postgres, cancellationToken);
        NpgsqlTransaction? transaction = null;
        try
        {
            transaction = await connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, cancellationToken);
            await ExecuteSnapshotStatementAsync(connection, HourlyEdgesReadOnlySql, StorageCommandDeadlines.ComposedReadSeconds, cancellationToken);
            /* #10279: the scoped names resolve to registry ids once, in this transaction, before the guard. The guard binds the array and so
               does the panel statement that follows on this connection (the snapshot hands it on), so both take the same ids. */
            var resolvedServerIds = serverScope is { Count: > 0 } ? await ResolveServerIdsAsync(connection, serverScope, cancellationToken) : null;
            var verdict = await ResolveHourlyEdgesVerdictAsync(connection, candidate, serverScope, composedSeconds, cancellationToken, unregisteredServers, resolvedServerIds);
            var moduleMapThrough = verdict is not null && readModuleMapWatermark
                ? await ReadModuleMapWatermarkInSnapshotAsync(connection, cancellationToken)
                : null;
            return new HourlyEdgesSnapshot(connection, transaction, verdict, moduleMapThrough, resolvedServerIds);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            NoteHourlyEdgesSnapshotStartFault(ex);
            if (transaction is not null)
            {
                await transaction.DisposeAsync();
            }

            await connection.DisposeAsync();

            return null;
        }
        catch (OperationCanceledException)
        {
            if (transaction is not null)
            {
                await transaction.DisposeAsync();
            }

            await connection.DisposeAsync();

            throw;
        }
    }

    /// <summary>Reads the module map's watermark on the snapshot connection. The read swallows its own faults and returns null, but
    /// a failed statement aborts the transaction, so the read runs under a savepoint that is always rolled back to: a fault is
    /// undone and the panel reads without the map, and a clean read loses nothing. A rollback that itself fails is rethrown to
    /// the snapshot begin, which abandons the snapshot.</summary>
    private static async Task<DateTime?> ReadModuleMapWatermarkInSnapshotAsync(NpgsqlConnection connection, System.Threading.CancellationToken cancellationToken)
    {
        await ExecuteSnapshotStatementAsync(connection, HourlyEdgesModuleMapSavepointSql, StorageCommandDeadlines.ComposedReadSeconds, cancellationToken);
        var watermark = await DarlingModuleMap.ReadWatermarkAsync(connection, cancellationToken);
        await ExecuteSnapshotStatementAsync(connection, HourlyEdgesModuleMapRollbackSql, StorageCommandDeadlines.ComposedReadSeconds, cancellationToken);
        return watermark;
    }

    /// <summary>Opens a REPEATABLE READ transaction on a composed panel's connection and makes it read only before any statement runs.
    /// Every statement reads one snapshot, including those after the registry id lookup (<see cref="ResolveServerIdsAsync"/>). The pool
    /// holds write grants, so a compiled statement that tried to change anything is refused here (SQLSTATE 25006). The caller disposes
    /// it (a rollback).</summary>
    internal static async Task<NpgsqlTransaction> BeginComposeReadOnlyTransactionAsync(
        NpgsqlConnection connection, System.Threading.CancellationToken cancellationToken)
    {
        var transaction = await connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, cancellationToken);
        try
        {
            await ExecuteSnapshotStatementAsync(connection, HourlyEdgesReadOnlySql, StorageCommandDeadlines.ComposedReadSeconds, cancellationToken);
            return transaction;
        }
        catch
        {
            await transaction.DisposeAsync();
            throw;
        }
    }

    private static async Task ExecuteSnapshotStatementAsync(
        NpgsqlConnection connection, string sql, int commandSeconds, System.Threading.CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = commandSeconds };
        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>
    /// #4605: runs the <see cref="IntervalRollupCountGuard"/> query or procedure stats SQL (#9357) on the snapshot connection
    /// under its own <c>statement_timeout</c>. Only a count of 0 passes. Any other count, an uncovered ledger, a fault or a
    /// timeout returns null and the panel reads raw.
    /// A store below the source's ledger rung is found by schema version, not by a fault, and logs nothing.
    /// The verdict carries the normalized scope, so it never serves another scope. <paramref name="unregisteredServers"/> (#5525)
    /// and <paramref name="resolvedServerIds"/> (#10279, resolved in this transaction) make the guard count the rows the
    /// panel reads. A failed guard rolls back to its savepoint. If that fails, it rethrows and the snapshot is abandoned.
    /// </summary>
    internal static async Task<ComposeHourlyEdgesVerdict?> ResolveHourlyEdgesVerdictAsync(
        NpgsqlConnection connection, ComposeHourlyEdgesCandidate candidate, IReadOnlyList<string>? serverScope, int composedSeconds,
        System.Threading.CancellationToken cancellationToken, IReadOnlyList<string>? unregisteredServers = null,
        IReadOnlyList<int>? resolvedServerIds = null)
    {
        var guardSeconds = HourlyEdgesGuardSeconds(composedSeconds);
        var scope = ComposeSourceRouter.NormalizeServerScope(serverScope);
        /* #10279: a scoped run that resolved its names in this transaction hands the ids over, and the guard scopes both sides by them (its
           $3 is then an int[]); a fleet run, or one that did not resolve, keeps the names form. */
        var byResolvedIds = scope is not null && resolvedServerIds is not null;
        try
        {
            await ExecuteSnapshotStatementAsync(connection, HourlyEdgesSavepointSql, StorageCommandDeadlines.ComposedReadSeconds, cancellationToken);

            /* A store before V164 has no ledger table, and its migration ends that state at the next start. Its schema version says so,
               so read it first (the Query Store wide-table route's own probe, #4617) and do not run a guard that cannot plan: the read
               stays a failed gate (gate_failures in get_read_latency) with no Warning per panel run. The probe sits inside the savepoint,
               so a fault in it is undone like the guard's, and ahead of the guard's statement timeout, so nothing needs putting back.
               Every guard fault, an undefined table on a store at the rung included, still reaches the catch and warns once. */
            int schemaVersion;
            await using (var probe = new NpgsqlCommand(QueryStoreWideSchemaVersionSql, connection) { CommandTimeout = StorageCommandDeadlines.ComposedReadSeconds })
            {
                schemaVersion = Convert.ToInt32(await probe.ExecuteScalarAsync(cancellationToken));
            }

            if (schemaVersion < IntervalRollupCountGuard.RungVersionFor(candidate.SourceTable))
            {
                ComposeReadNotes.Note(ReadFallback.GateFailed);
                return null;
            }

            /* #9960: from V323 the guard reads the rollup's hourly sample-count child for the hours it holds current. The child exists only where
               the rollup is a continuous aggregate and the ensure sweep has created it, so its presence is read in the same snapshot, and a store
               without it compiles the plain form. */
            var withSampleCounts = false;
            /* #10226: the guard proves the relation the panel's middle hours read, which is the candidate's, and reads that relation's own child: the
               interval hourly's from V323, the io hourly's from V331. The io hourly is a separate materialization, so the interval child proves nothing
               about it. A store below the child's rung, or without the child, compiles the plain form over the same relation. */
            if (schemaVersion >= IntervalRollupCountGuard.SampleCountRungVersionFor(candidate.SourceTable, candidate.SuccessorView))
            {
                await using var countProbe = new NpgsqlCommand(SampleCountViewProbeSql, connection) { CommandTimeout = StorageCommandDeadlines.ComposedReadSeconds };
                countProbe.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text, Value = "collect." + IntervalRollupCountGuard.SampleCountViewFor(candidate.SourceTable, candidate.SuccessorView) });
                withSampleCounts = await countProbe.ExecuteScalarAsync(cancellationToken) is true;
            }

            await ExecuteSnapshotStatementAsync(connection, HourlyEdgesGuardTimeoutSql(guardSeconds), StorageCommandDeadlines.ComposedReadSeconds, cancellationToken);

            long mismatches;
            /* Bound to a local so the construction reads `new NpgsqlCommand(<identifier>, connection)`, the shape McpReadCommandTimeoutTests'
               store-receiver census recognises; a method call as the first argument is an unclassifiable receiver there (#5525). */
            var guardSql = IntervalRollupCountGuard.SqlFor(candidate.SourceTable, unregisteredServers is { Count: > 0 }, withSampleCounts, candidate.SuccessorView, byResolvedIds);
            await using (var guard = new NpgsqlCommand(guardSql, connection) { CommandTimeout = guardSeconds + HourlyEdgesGuardClientHeadroomSeconds })
            {
                guard.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(candidate.HourStartUtc, DateTimeKind.Unspecified) });
                guard.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(candidate.HourEndUtc, DateTimeKind.Unspecified) });
                if (byResolvedIds)
                {
                    guard.Parameters.Add(new NpgsqlParameter
                    {
                        NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Integer,
                        Value = resolvedServerIds!.ToArray(),
                    });
                }
                else
                {
                    guard.Parameters.Add(new NpgsqlParameter
                    {
                        NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text,
                        Value = scope is null ? DBNull.Value : scope.ToArray(),
                    });
                }

                if (unregisteredServers is { Count: > 0 })
                {
                    /* #5525: the names the registry does not hold, matched on the row's stored name, exactly as the panel read matches them. */
                    guard.Parameters.Add(new NpgsqlParameter
                    {
                        NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text,
                        Value = unregisteredServers.ToArray(),
                    });
                }

                mismatches = Convert.ToInt64(await guard.ExecuteScalarAsync(cancellationToken));
            }

            await ExecuteSnapshotStatementAsync(connection, HourlyEdgesRestoreTimeoutSql, StorageCommandDeadlines.ComposedReadSeconds, cancellationToken);

            /* The hour ledger does not cover the window yet (its counted_since is after the window start, or its state row is missing).
               That is an expected state, not a fault and not a mismatch: nothing is logged, the scope notes the reason so the read shows
               as a fallback in get_read_latency, and the panel reads raw on this same transaction (#4605). */
            if (mismatches == IntervalRollupCountGuard.UncoveredResult)
            {
                ComposeReadNotes.Note(ReadFallback.LedgerUncovered);
                return null;
            }

            /* #9883: a covered window whose ledger and rollup counts differ is noted, so the fallback to raw shows in get_read_latency. */
            if (mismatches != 0)
            {
                ComposeReadNotes.Note(ReadFallback.LedgerMismatch);
            }

            return mismatches == 0
                ? new ComposeHourlyEdgesVerdict(candidate.SourceTable, candidate.HourStartUtc, candidate.HourEndUtc, scope, candidate.SuccessorView)
                : null;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            ComposeReadNotes.NoteFallback(ReadFallback.GateFailed, "#4605 compose hourly-edges count guard", ex);

            try
            {
                await ExecuteSnapshotStatementAsync(connection, HourlyEdgesRollbackToSavepointSql, StorageCommandDeadlines.ComposedReadSeconds, cancellationToken);
            }
            catch (Exception rollbackEx) when (rollbackEx is not OperationCanceledException)
            {
                ComposeReadNotes.Warn("#4605 compose hourly-edges guard rollback failed", rollbackEx);
                rollbackEx.Data[HourlyEdgesLoggedKey] = true;

                /* The transaction cannot be trusted (the client timer may have broken the connection): rethrow to the snapshot
                   begin, which disposes it and returns no snapshot, so the panel reads raw on a fresh connection. */
                throw;
            }

            return null;
        }
    }

    /// <summary>#9883: the short reason noted with the read's source. A split Query Store read says <c>split_raw_servers</c>. A raw read
    /// of a source the hourly-edges route serves says why that route was not taken: the router's first failed gate
    /// (<paramref name="hourlyEdgesRefusal"/>), or <c>hourly_edges_guard_not_passed</c> for a candidate whose count guard failed.
    /// Null for an interval-table or hourly read and for a source the route does not serve.</summary>
    internal static string? ReadSourceReason(string readSource, bool splitRawServers, bool hourlyEdgesCandidate, string? hourlyEdgesRefusal)
    {
        if (splitRawServers)
        {
            return "split_raw_servers";
        }

        if (readSource != ComposeReadSources.Raw)
        {
            return null;
        }

        return hourlyEdgesCandidate ? "hourly_edges_guard_not_passed" : hourlyEdgesRefusal;
    }

    /// <summary>#7729: the earliest <c>bucket</c> of a time-series answer (UTC, written with a Z by <see cref="BucketAwareJson"/>), or null when no row
    /// carries one. The row-cap notice names it as where the capped data starts.</summary>
    internal static DateTime? EarliestBucket(JsonArray rows) => BucketExtent(rows)?.First;

    /// <summary>The earliest and the latest <c>bucket</c> of a time-series answer (UTC), or null when no row carries one.</summary>
    private static (DateTime First, DateTime Last)? BucketExtent(JsonArray rows)
    {
        (DateTime First, DateTime Last)? extent = null;
        foreach (var node in rows)
        {
            if (node is JsonObject row && row["bucket"] is JsonValue value && value.TryGetValue<string>(out var text)
                && DateTime.TryParse(text, CultureInfo.InvariantCulture, DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal, out var at))
            {
                extent = extent is { } e ? (at < e.First ? at : e.First, at > e.Last ? at : e.Last) : (at, at);
            }
        }

        return extent;
    }

    /// <summary>Whether values of this measure and aggregate may be summed: a sum, a count or a weighted total.</summary>
    private static bool AddsUp(ComposeMeasure measure, ComposeAggregate aggregate) =>
        measure.Kind == MeasureKind.Ratio
            ? measure.RatioMode == MeasureRatioMode.WeightedSum
            : aggregate is ComposeAggregate.Sum or ComposeAggregate.Count;

    /// <summary>The sentence that says the first or last point of a series of sums or counts covers only part of its bucket, because
    /// the window starts or ends inside it. Null when every point is whole, and for an average, an extreme or a ratio with a denominator.</summary>
    /// <param name="windowStart">Where the counted data starts: the window's start, or the data's own start when that is later.</param>
    internal static string? PartialBucketNote(PanelPlan plan, ComposeTimeBucket bucket, JsonArray rows, DateTime windowStart, DateTime countedTo)
    {
        if (bucket == ComposeTimeBucket.None
            || !(AddsUp(plan.Measure, plan.Aggregate) || (plan.Overlay is { } overlay && AddsUp(overlay.Measure, overlay.Aggregate)))
            || BucketExtent(rows) is not { } extent)
        {
            return null;
        }

        var firstCut = extent.First < windowStart;
        var lastCut = extent.Last.AddSeconds(MeasureCatalog.BucketSeconds(bucket)) > countedTo;
        if (!firstCut && !lastCut)
        {
            return null;
        }

        var points = extent.First == extent.Last ? "This point counts"
            : firstCut && lastCut ? "The first and last points count"
            : firstCut ? "The first point counts" : "The last point counts";
        return points + " only part of " + (bucket == ComposeTimeBucket.Hour ? "an " : "a ") + MeasureCatalog.WireName(bucket) + ".";
    }

    /// <summary>Runs a compiled composed query on the viewer pool and serializes its rows to a JSON array of
    /// <c>{column: value}</c> objects — generic over the SELECT shape (bucket / group dims / value).</summary>
    internal static async Task<JsonArray> RunComposedQueryAsync(
        NpgsqlDataSource postgres, ComposeCompiled compiled, int clientDeadlineSeconds, System.Threading.CancellationToken cancellationToken,
        NpgsqlConnection? sharedConnection = null)
    {
        /* The connection is opened first and on its own, so a pool-wait or connect timeout (also an
           NpgsqlException over a TimeoutException) is never mistaken for the client timer of a running
           statement. Only a timeout raised below, while the statement executes, becomes the marker.
           A caller that already holds the run's connection (the hourly-edges snapshot, #4605) passes it and keeps
           ownership; every other caller leaves it null and this method opens, and disposes, its own. */
        NpgsqlConnection? ownedConnection = null;
        NpgsqlTransaction? ownedTransaction = null;
        if (sharedConnection is null)
        {
            ownedConnection = await OpenComposeConnectionAsync(postgres, cancellationToken);
            ownedTransaction = await BeginComposeReadOnlyTransactionAsync(ownedConnection, cancellationToken);
        }

        await using var ownedScope = ownedConnection;
        await using var ownedTransactionScope = ownedTransaction;
        var connection = sharedConnection ?? ownedConnection!;
        var priorHashMemMultiplier = await RaiseModuleKeyHashLimitAsync(connection, compiled, cancellationToken);
        await using var command = new NpgsqlCommand(compiled.Sql, connection, ownedTransaction);
        command.CommandTimeout = clientDeadlineSeconds;
        foreach (var parameter in compiled.Parameters)
        {
            command.Parameters.Add(parameter);
        }

        var rows = new JsonArray();
        try
        {
            /* #10279: the id lookup is a statement of this run, so a client timeout of its own is the statement's timeout. */
            await BindServerIdsAsync(connection, compiled, cancellationToken);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                var row = new JsonObject();
                for (var i = 0; i < reader.FieldCount; i++)
                {
                    row[reader.GetName(i)] = reader.IsDBNull(i) ? null : BucketAwareJson(reader.GetName(i), reader.GetValue(i));
                }

                rows.Add(row);
            }
        }
        catch (NpgsqlException ex) when (ex.InnerException is TimeoutException)
        {
            throw new ComposeStatementClientTimeoutException(ex);
        }

        /* An owned transaction ends here, and its SET LOCAL with it. A shared one belongs to the caller, who may run more
           statements in it, so the multiplier the statement raised is put back. */
        if (sharedConnection is not null && priorHashMemMultiplier is not null)
        {
            await RestoreHashMemMultiplierAsync(connection, priorHashMemMultiplier, cancellationToken);
        }

        return rows;
    }

    /// <summary>#9960: the least hash limit (<c>work_mem</c> times <c>hash_mem_multiplier</c>), in bytes, that a statement folding its
    /// ad hoc handles (<see cref="ComposeCompiled.FoldsAdHocHandles"/>) runs under.</summary>
    internal const long ModuleKeyHashLimitBytes = 64L * 1024 * 1024;

    /// <summary>#9960: PostgreSQL's ceiling on <c>hash_mem_multiplier</c>.</summary>
    private const int HashMemMultiplierCeiling = 1000;

    /// <summary>#9960: raises <c>hash_mem_multiplier</c>, transaction local, so <c>work_mem</c> times it is at least
    /// <see cref="ModuleKeyHashLimitBytes"/> (held to the setting's ceiling), and never lowers it. The value is computed from the
    /// session's own <c>work_mem</c>, in SQL, and the statement returns the multiplier in force before it. The prior value is read in a
    /// materialized CTE, so it is read before <c>set_config</c> runs.</summary>
    internal static readonly string RaiseModuleKeyHashLimitSql = string.Create(CultureInfo.InvariantCulture, $@"WITH prior AS MATERIALIZED (SELECT current_setting('hash_mem_multiplier') AS value)
SELECT prior.value, set_config('hash_mem_multiplier',
    GREATEST(prior.value::float8, LEAST({HashMemMultiplierCeiling}::float8, {ModuleKeyHashLimitBytes}::float8 / pg_size_bytes(current_setting('work_mem'))))::text,
    true)
FROM prior");

    /// <summary>#9960: puts <c>hash_mem_multiplier</c> back to the value <see cref="RaiseModuleKeyHashLimitSql"/> returned, still transaction local.</summary>
    private const string RestoreHashMemMultiplierSql = "SELECT set_config('hash_mem_multiplier', $1, true)";

    /// <summary>
    /// #9960: the ad hoc fold hash joins every fact row to the module keys, and keys over <c>work_mem</c> times
    /// <c>hash_mem_multiplier</c> send fact rows to temporary files. Raises the multiplier for this transaction (every hash
    /// node of the statement may use it) and returns the earlier value, or null without the fold.
    /// </summary>
    internal static async Task<string?> RaiseModuleKeyHashLimitAsync(
        NpgsqlConnection connection, ComposeCompiled compiled, System.Threading.CancellationToken cancellationToken)
    {
        if (!compiled.FoldsAdHocHandles)
        {
            return null;
        }

        await using var command = new NpgsqlCommand(RaiseModuleKeyHashLimitSql, connection) { CommandTimeout = StorageCommandDeadlines.ComposedReadSeconds };
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            throw new InvalidOperationException("The hash limit statement returned no row.");
        }

        return reader.GetString(0);
    }

    private static async Task RestoreHashMemMultiplierAsync(NpgsqlConnection connection, string prior, System.Threading.CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(RestoreHashMemMultiplierSql, connection) { CommandTimeout = StorageCommandDeadlines.ComposedReadSeconds };
        command.Parameters.Add(new NpgsqlParameter { Value = prior, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text });
        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>#10279 test seam: awaited on the calling async flow just before the id lookup's statement runs, so a test holds the lookup,
    /// or fails it with the driver's client timeout, without the clock. Unset in the product. An AsyncLocal, so a hook is seen only by the
    /// runs its own test starts.</summary>
    internal static readonly System.Threading.AsyncLocal<Func<System.Threading.CancellationToken, Task>?> BeforeServerIdsLookup = new();

    /// <summary>#10279 test seam: awaited on the calling async flow right after the id lookup has read its rows and before the statement that
    /// follows it runs, so a test commits a change on another connection in exactly that gap. Unset in the product. An AsyncLocal, so a hook
    /// is seen only by the runs its own test starts.</summary>
    internal static readonly System.Threading.AsyncLocal<Func<System.Threading.CancellationToken, Task>?> AfterServerIdsLookup = new();

    /// <summary>
    /// #10279: the registry ids of <paramref name="names"/> (<see cref="ServerScopeSql.ResolveIdsSql"/>), on the caller's connection and
    /// open transaction. A name two rows carry resolves to both ids, and an unregistered name to none, so the answer can be empty. The
    /// compiled statement reads an empty scope as no registered rows, never as the fleet.
    /// </summary>
    internal static async Task<int[]> ResolveServerIdsAsync(
        NpgsqlConnection connection, IReadOnlyList<string> names, System.Threading.CancellationToken cancellationToken)
    {
        if (BeforeServerIdsLookup.Value is { } before)
        {
            await before(cancellationToken);
        }

        /* Bound to a local so the construction reads `new NpgsqlCommand(<identifier>, connection)`, the shape the store-receiver census
           recognises. */
        var resolveSql = ServerScopeSql.ResolveIdsSql;
        await using var command = new NpgsqlCommand(resolveSql, connection) { CommandTimeout = StorageCommandDeadlines.ComposedReadSeconds };
        command.Parameters.Add(new NpgsqlParameter
        {
            NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Text,
            Value = names.Distinct(StringComparer.Ordinal).ToArray(),
        });
        var ids = new List<int>();
        await using (var reader = await command.ExecuteReaderAsync(cancellationToken))
        {
            while (await reader.ReadAsync(cancellationToken))
            {
                ids.Add(reader.GetInt32(0));
            }
        }

        if (AfterServerIdsLookup.Value is { } after)
        {
            await after(cancellationToken);
        }

        return ids.ToArray();
    }

    /// <summary>#10279: sets the compiled statement's ids parameter (<see cref="ComposeCompiled.ServerIdsParameter"/>) to
    /// <paramref name="serverIds"/>, the array a run already resolved in the transaction the statement runs in. A statement that does not
    /// scope by resolved ids has no such parameter and is left alone.</summary>
    internal static void BindServerIds(ComposeCompiled compiled, IReadOnlyList<int> serverIds)
    {
        if (compiled.ServerIdsParameter is { } parameter)
        {
            parameter.Value = serverIds.ToArray();
        }
    }

    /// <summary>#10279: resolves the scoped names of <paramref name="compiled"/> (<see cref="ResolveServerIdsAsync"/>) on
    /// <paramref name="connection"/>, in the transaction the caller has open on it, and binds the answer to the statement's ids parameter.
    /// A statement with no ids parameter, or whose parameter a run already bound (the hourly-edges snapshot's array), is left alone.</summary>
    internal static async Task BindServerIdsAsync(
        NpgsqlConnection connection, ComposeCompiled compiled, System.Threading.CancellationToken cancellationToken)
    {
        if (compiled.ServerIdsParameter is { Value: null } parameter)
        {
            parameter.Value = await ResolveServerIdsAsync(connection, compiled.ServerScopeNames!, cancellationToken);
        }
    }

    /// <summary>Compiles and runs the panel's event-annotation overlays on the viewer pool, returning the top-level <c>annotations</c>
    /// array: one <c>{source, events:[{ts, label}]}</c> per requested source (empty events when a source has none in the window). Each
    /// query is catalog-only, schema-qualified <c>collect.*</c>, window and server scoped, and capped, under the viewer
    /// <c>statement_timeout</c>. A failing overlay query fails the run with a clear 400 instead of silently dropping markers.</summary>
    private static async Task<JsonArray> RunAnnotationsAsync(
        NpgsqlDataSource postgres, PanelPlan plan, ComposeRunContext runContext, int clientDeadlineSeconds, IReadOnlyList<int>? resolvedServerIds,
        System.Threading.CancellationToken cancellationToken)
    {
        var annotations = new JsonArray();
        var serverClocks = plan.Annotations.Any(a => a.Frame == AnnotationClockFrame.ServerLocal)
            ? await ReadServerClocksAsync(postgres, runContext, clientDeadlineSeconds, cancellationToken, resolvedServerIds)
            : ComposeCompiler.NoServerClocks;
        foreach (var (source, compiled) in ComposeCompiler.CompileAnnotations(plan, runContext, serverClocks))
        {
            /* #10279: the ids the run's panel read resolved; a statement without an ids parameter, or a run that holds none, is left alone and
               resolves its own in RunComposedQueryAsync. */
            if (resolvedServerIds is not null)
            {
                BindServerIds(compiled, resolvedServerIds);
            }

            var events = await RunComposedQueryAsync(postgres, compiled, clientDeadlineSeconds, cancellationToken);
            annotations.Add(new JsonObject { ["source"] = source, ["events"] = events });
        }

        return annotations;
    }

    /// <summary>Each panel server's clock, read before a server-local annotation query so that query can place
    /// every marker by the offset in force on its own date (#4821). Same pool and same timeout as the
    /// annotation queries; a failure surfaces through the caller's try/catch the same way. <paramref name="resolvedServerIds"/> is the
    /// array the run's panel read already resolved (#10279); with it the read binds that array, and without it the read resolves its own.</summary>
    internal static async Task<IReadOnlyDictionary<string, PerformanceMonitor.Analysis.Baselines.ServerClock>> ReadServerClocksAsync(
        NpgsqlDataSource postgres, ComposeRunContext runContext, int clientDeadlineSeconds, System.Threading.CancellationToken cancellationToken,
        IReadOnlyList<int>? resolvedServerIds = null)
    {
        var compiled = ComposeCompiler.CompileServerClockRead(runContext);
        if (resolvedServerIds is not null)
        {
            BindServerIds(compiled, resolvedServerIds);
        }

        await using var connection = await OpenComposeConnectionAsync(postgres, cancellationToken);
        await using var transaction = await BeginComposeReadOnlyTransactionAsync(connection, cancellationToken);
        await using var command = new NpgsqlCommand(compiled.Sql, connection, transaction);
        command.CommandTimeout = clientDeadlineSeconds;
        foreach (var parameter in compiled.Parameters)
        {
            command.Parameters.Add(parameter);
        }

        try
        {
            /* #10279: the id lookup is a statement of this read, so a client timeout of its own is the statement's timeout. */
            await BindServerIdsAsync(connection, compiled, cancellationToken);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            return await ComposeCompiler.ReadServerClocksAsync(reader, cancellationToken);
        }
        catch (NpgsqlException ex) when (ex.InnerException is TimeoutException)
        {
            throw new ComposeStatementClientTimeoutException(ex);
        }
    }

    /// <summary>#11922: a row's <c>bucket</c> is the date_bin of a collection time, a UTC instant, so it carries the Z like the window's own
    /// instants. Any other time column keeps <see cref="DbValueToJson"/>'s bare text: its zone depends on the source.</summary>
    internal static JsonValue? BucketAwareJson(string column, object value) =>
        value is DateTime at && string.Equals(column, "bucket", StringComparison.Ordinal)
            ? JsonValue.Create(McpHelpers.FormatUtcInstant(at))
            : DbValueToJson(value);

    internal static JsonValue? DbValueToJson(object value) => value switch
    {
        DateTime dt => JsonValue.Create(dt.ToString("yyyy-MM-ddTHH:mm:ss", CultureInfo.InvariantCulture)),
        double d => JsonValue.Create(d),
        float f => JsonValue.Create((double)f),
        decimal m => JsonValue.Create((double)m),
        long l => JsonValue.Create(l),
        int n => JsonValue.Create(n),
        short s => JsonValue.Create((int)s),
        bool b => JsonValue.Create(b),
        string str => JsonValue.Create(str),
        _ => JsonValue.Create(value.ToString()),
    };
}
