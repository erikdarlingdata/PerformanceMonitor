/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Service.Hosting;

/// <summary>
/// #4276: turns an unhandled web-route exception into one log line and a JSON body like <c>ErrorResult</c>, shared by the
/// backstop and the <c>/api/read/*</c> dispatcher so they cannot drift. It takes the service's <see cref="ILogger"/>:
/// <c>ConfigurePipeline</c> clears the web host's log providers, so <c>app.Logger</c> writes nowhere.
/// </summary>
internal static class DarlingWebFailureLog
{
    /// <summary>The body's message for a statement timeout — deliberately silent on WHERE it timed out or
    /// why; that detail is in the service log, not on the wire to whoever is holding the browser.</summary>
    internal const string TimeoutMessage = "The store took too long to answer this read. Try again in a moment.";

    /// <summary>The body's message for anything else. Never the exception text (ruled #4276): a stack-shaped
    /// string on the wire is an information leak for no reader's benefit — the service log carries the real
    /// exception for whoever can act on it.</summary>
    internal const string GenericMessage = "Something went wrong answering this request. The service log names what failed.";

    /// <summary>
    /// A statement timeout on either side of the connection: the server cancelling at its own <c>statement_timeout</c>
    /// (<see cref="PostgresException"/>, SQLSTATE <c>57014</c>), or Npgsql's client-side <c>CommandTimeout</c> elapsing first (an
    /// <see cref="NpgsqlException"/> wrapping a <see cref="TimeoutException"/>). A bare <see cref="TimeoutException"/> is accepted
    /// too so a hand-built test exception classifies like the real one.
    /// </summary>
    internal static bool IsStatementTimeout(Exception exception) =>
        exception is PostgresException { SqlState: "57014" }
        || exception is TimeoutException
        || (exception is NpgsqlException && exception.InnerException is TimeoutException);

    /// <summary>
    /// #4283: <see cref="IsStatementTimeout(Exception)"/> for a tool that already stringified its exception.
    /// <see cref="PostgresException"/>'s message starts with the untranslated <c>57014</c>, so match the code, not the
    /// <c>lc_messages</c>-dependent text.
    ///
    /// <para>A client <c>CommandTimeout</c> has no SQLSTATE and fires first on MCP and web reads (#8570), so
    /// <c>McpHelpers.ErrorSentence</c> puts <see cref="McpHelpers.CommandTimeoutToken"/> there, and either token matches.</para>
    ///
    /// <para>Anchored to the start, with the token right after a known prefix, so a <c>57014</c> in a port or identifier later
    /// in the sentence does not match.</para>
    /// </summary>
    private static readonly Regex s_sentenceTimeoutToken = SentenceTokenRegex("(?:57014|" + Regex.Escape(McpHelpers.CommandTimeoutToken) + ")");

    internal static bool IsStatementTimeoutSentence(string sentence) =>
        sentence is not null && s_sentenceTimeoutToken.IsMatch(sentence);

    private static readonly Regex s_sentenceClientTimeoutToken = SentenceTokenRegex(Regex.Escape(McpHelpers.CommandTimeoutToken));

    /// <summary>#8570: true when the sentence carries <see cref="McpHelpers.CommandTimeoutToken"/> where a SQLSTATE would sit, which
    /// is a tool-caught CLIENT command timeout (the store never raised 57014 for it). <see cref="IsStatementTimeoutSentence"/> takes
    /// this and a real 57014 alike; the slow-read record's <c>error_class</c> needs to tell them apart.</summary>
    internal static bool IsClientTimeoutSentence(string sentence) =>
        sentence is not null && s_sentenceClientTimeoutToken.IsMatch(sentence);

    /// <summary>#7938: the same anchored shape for the store's <c>temp_file_limit</c> refusal (SQLSTATE 53400,
    /// <c>configuration_limit_exceeded</c>, #4605). A tool that caught the store refusing a read's on-disk spill leaves
    /// <c>"Error during {op}: 53400: temporary file size exceeds temp_file_limit (…)"</c>, which
    /// <see cref="ReadOutcomeClassifier.ClassifySentence"/> records as <see cref="ReadOutcome.Limit"/>.</summary>
    private static readonly Regex s_sentenceLimitToken = SentenceTokenRegex(ReadOutcomeClassifier.ConfigurationLimitExceeded);

    internal static bool IsConfigurationLimitSentence(string sentence) =>
        sentence is not null && s_sentenceLimitToken.IsMatch(sentence);

    /// <summary>The sentence matcher for one SQLSTATE: the token right after one of the three known prefixes, and nowhere else.</summary>
    private static Regex SentenceTokenRegex(string sqlState) => new(
        $@"^(Error during [^:]+: |Error running query: |{Regex.Escape(Mcp.DarlingServerResolver.RegistryReadFaultPrefix)}){sqlState}: ",
        RegexOptions.Compiled);

    /// <summary>The same anchored shape for the store's permission-denied SQLSTATE: a tool that caught the store's refusal of a write
    /// leaves <c>"Error during {op}: 42501: permission denied ..."</c>.</summary>
    private static readonly Regex s_sentencePermissionToken = new(@"^Error during [^:]+: 42501: ", RegexOptions.Compiled);

    /// <summary>
    /// The one place a web write the store refuses for privilege becomes the 403 sentence of <see cref="DarlingWebStoreWrites.Refused"/>
    /// (the web host is on the read-only <c>viewer</c> login when the <c>web</c> login's credential is missing, or the operator's
    /// login has no write grant). True only for a write request (<see cref="RequestTracking.IsWrite"/>): a refused read is a fault
    /// and keeps its 500.
    /// </summary>
    internal static bool TryWriteRefusal(string sentence, out string message)
    {
        if (s_requestReported.Value is { IsWrite: true } box && sentence is not null && s_sentencePermissionToken.IsMatch(sentence))
        {
            message = DarlingWebStoreWrites.Refused("make this change", box.ManagedStore, webLoginWrite: true);
            return true;
        }

        message = string.Empty;
        return false;
    }

    /// <summary>The SQLSTATE named in the log line, or "(none)" for anything that isn't a
    /// <see cref="PostgresException"/> — a client-side timeout and a plain bug both carry none.</summary>
    private static string SqlState(Exception exception) =>
        (exception as PostgresException)?.SqlState ?? "(none)";

    /// <summary>W12: why a timeout-shaped exception happened. A server-side <c>statement_timeout</c> carries SQLSTATE
    /// 57014; anything else here is Npgsql giving up waiting on its own side: the command's client deadline, or the wait for
    /// a free pooled connection. The driver words those two the same way, and the exception text is never read (#4283), so
    /// the line names both rather than guessing one.</summary>
    internal static string Cause(Exception exception)
    {
        return SqlState(exception) == "57014" ? "statement_timeout" : "client_timeout_or_pool_wait";
    }

    /// <summary>What one request's failure reporting tracks: whether a failure line was written, and the server name the
    /// registry gave the read (<see cref="NoteResolvedServer"/>).</summary>
    internal sealed class RequestTracking
    {
        /// <summary>True once <see cref="Report(ILogger,string,long,Exception,System.Threading.CancellationToken)"/> or its sentence twin wrote the request's line.</summary>
        public bool Reported { get; set; }

        /// <summary>The name the registry resolved the read's server to, or null when the read resolved none.</summary>
        public string? ServerName { get; set; }

        /// <summary>True once the request got through the auth gate (or, on a server with none, the Host guard), so a throw after
        /// that point is a signed-in caller's failure. A throw before it can come from a caller nobody has authenticated, and the
        /// observer sends that line through a throttle (L1, round 2).</summary>
        public bool PassedAuth { get; set; }

        /// <summary>True when the request's method changes state (anything but GET, HEAD and OPTIONS), so a store refusal for privilege
        /// is a write the web login cannot make and not a read that failed.</summary>
        public bool IsWrite { get; set; }

        /// <summary>True when the host runs on the managed store, which picks the words of the refusal sentence.</summary>
        public bool ManagedStore { get; set; }
    }

    private static readonly System.Threading.AsyncLocal<RequestTracking?> s_requestReported = new();

    /// <summary>W12: starts tracking whether the current request's failure got a log line. The outermost observer calls it
    /// before anything else runs; <see cref="Report(ILogger,string,long,Exception,System.Threading.CancellationToken)"/> and its sentence twin tick the
    /// box, so a 5xx answered WITHOUT a report is the one the observer reports (<see cref="ReportUnlogged"/>).</summary>
    internal static RequestTracking BeginRequestTracking()
    {
        var box = new RequestTracking();
        s_requestReported.Value = box;
        return box;
    }

    /// <summary>Round 2, L1: the auth gate (or the Host guard of a server with none) calls this once the request is let through.
    /// Ignored outside a tracked request.</summary>
    internal static void NotePassedAuth()
    {
        if (s_requestReported.Value is { } box) box.PassedAuth = true;
    }

    /// <summary>Ticks the request's tracking as reported without writing a line: the observer's throttled arm uses it when the
    /// throttle folded the line, so the post-check does not write a second one for the same request.</summary>
    internal static void MarkReported()
    {
        var box = s_requestReported.Value;
        if (box is not null) box.Reported = true;
    }

    /// <summary>S5: the server resolver notes the registry's own name for the server a read resolved, so a failure line names the
    /// server as the registry does (a name the diagnostics bundle's aliaser knows whole) and not as the request spelled it.
    /// Ignored outside a tracked request.</summary>
    internal static void NoteResolvedServer(string? serverName)
    {
        if (s_requestReported.Value is { } box && !string.IsNullOrEmpty(serverName)) box.ServerName ??= serverName;
    }

    /// <summary>
    /// W12: the one log line for an /api answer of 500 or more that no failure report covered, so a 5xx never leaves the service
    /// log empty. Warning for 503, Error for the rest. <paramref name="route"/> is <see cref="RouteOf"/>'s text.
    /// </summary>
    internal static void ReportUnlogged(ILogger logger, string route, int status, long elapsedMs)
    {
        var safeRoute = DarlingHttpRefusalLog.Sanitize(route, 256);
        if (status == StatusCodes.Status503ServiceUnavailable)
        {
            logger.LogWarning(
                "Web dashboard read {Route} answered HTTP {Status} after {ElapsedMs} ms ({Kind}): the route gave no cause of its own",
                safeRoute, status, elapsedMs, "unreported");
            return;
        }

        logger.LogError(
            "Web dashboard read {Route} answered HTTP {Status} after {ElapsedMs} ms ({Kind}): the route gave no cause of its own",
            safeRoute, status, elapsedMs, "unreported");
    }

    /// <summary>W12: the request's path, plus the server the read named (<c>server</c> or <c>server_name</c>) so a failed read's line
    /// says which server it was for. The server is written as the registry names it when the read resolved one
    /// (<see cref="NoteResolvedServer"/>), otherwise the request's text goes through <see cref="BundleAliaser"/>, which rewrites what
    /// it can recognise without a name list (IP addresses, secrets). The caller sanitizes the whole route.</summary>
    internal static string RouteOf(HttpRequest request)
    {
        var path = request.Path.Value ?? "/";
        var server = s_requestReported.Value?.ServerName
            ?? (request.Query.TryGetValue("server", out var a) && a.Count > 0 && !string.IsNullOrEmpty(a[0]) ? AliasRequestText(a[0])
            : request.Query.TryGetValue("server_name", out var b) && b.Count > 0 && !string.IsNullOrEmpty(b[0]) ? AliasRequestText(b[0])
            : null);
        return server is null ? path : path + " (server " + server + ")";
    }

    /// <summary>The request text through a bundle aliaser that knows no names: its secret guard and address rewrite still apply.
    /// Capped first, so a long value is not scanned in full.</summary>
    private static string? AliasRequestText(string? text)
    {
        if (string.IsNullOrEmpty(text)) return null;
        var capped = text.Length > 256 ? text[..256] : text;
        return new BundleAliaser().Alias(capped);
    }

    /// <summary>
    /// The one log line for a failed request (#4276): Warning for a timeout, Error otherwise, not throttled. The observer sits
    /// ahead of the Host guard and auth gate, so a throw that may be unauthenticated goes through the refusal log's throttle
    /// first (<see cref="RequestTracking.PassedAuth"/>). <paramref name="route"/> is request-supplied, so it is sanitized.
    ///
    /// <para><paramref name="requestAborted"/> (#5678) is required so no site forgets it: once fired, the line is Debug. A
    /// site with no request passes <see cref="CancellationToken.None"/>.</para>
    /// </summary>
    internal static void Report(ILogger logger, string route, long elapsedMs, Exception exception, CancellationToken requestAborted)
    {
        var safeRoute = DarlingHttpRefusalLog.Sanitize(route, 256);
        MarkReported();

        if (requestAborted.IsCancellationRequested)
        {
            // #5678: the caller left, so what failed was a request nobody is waiting on (a store connect that timed out after the
            // browser went away is the usual shape). One Debug line keeps the trace; no Warning or Error blames the service.
            logger.LogDebug(
                exception,
                "Web dashboard read {Route} failed after {ElapsedMs} ms for a caller that had already left ({Kind}): {ExceptionType}, SQLSTATE {SqlState}",
                safeRoute, elapsedMs, "caller_gone", exception.GetType().Name, SqlState(exception));
            return;
        }

        if (IsStatementTimeout(exception))
        {
            logger.LogWarning(
                exception,
                "Web dashboard read {Route} timed out after {ElapsedMs} ms ({Kind}, cause {Cause}): {ExceptionType}, SQLSTATE {SqlState}",
                safeRoute, elapsedMs, "timeout", Cause(exception), exception.GetType().Name, SqlState(exception));
            return;
        }

        logger.LogError(
            exception,
            "Web dashboard read {Route} failed after {ElapsedMs} ms ({Kind}): {ExceptionType}, SQLSTATE {SqlState}",
            safeRoute, elapsedMs, "error", exception.GetType().Name, SqlState(exception));
    }

    /// <summary>
    /// <see cref="Report(ILogger,string,long,Exception,System.Threading.CancellationToken)"/>'s twin for a tool-caught failure (#4283):
    /// no <see cref="Exception"/> survives, so the line carries the sentence itself. <paramref name="route"/> is sanitized as in the
    /// exception overload. The sentence is not, because it is our own <c>McpHelpers.ErrorSentence</c> output.
    /// </summary>
    internal static void Report(ILogger logger, string route, long elapsedMs, string sentence, CancellationToken requestAborted)
    {
        var safeRoute = DarlingHttpRefusalLog.Sanitize(route, 256);
        MarkReported();

        if (requestAborted.IsCancellationRequested)
        {
            // #5678: as the exception overload: a caller who left gets one Debug line, not a failure line.
            logger.LogDebug(
                "Web dashboard read {Route} failed after {ElapsedMs} ms for a caller that had already left ({Kind}): {Sentence}",
                safeRoute, elapsedMs, "caller_gone", sentence);
            return;
        }

        if (IsStatementTimeoutSentence(sentence))
        {
            logger.LogWarning(
                "Web dashboard read {Route} timed out after {ElapsedMs} ms ({Kind}): {Sentence}",
                safeRoute, elapsedMs, "timeout", sentence);
            return;
        }

        logger.LogError(
            "Web dashboard read {Route} failed after {ElapsedMs} ms ({Kind}): {Sentence}",
            safeRoute, elapsedMs, "error", sentence);
    }

    /// <summary>The HTTP status a failure answers with: 503 for a timeout (tell-apart-from-a-bug, per the
    /// issue), 500 for anything else.</summary>
    internal static int StatusCode(Exception exception) => StatusCodeFor(IsStatementTimeout(exception));

    /// <summary><see cref="StatusCode(Exception)"/>'s twin over the tool-caught sentence.</summary>
    internal static int StatusCode(string sentence) => StatusCodeFor(IsStatementTimeoutSentence(sentence));

    private static int StatusCodeFor(bool isTimeout) =>
        isTimeout ? StatusCodes.Status503ServiceUnavailable : StatusCodes.Status500InternalServerError;

    /// <summary>The response body: <c>{"error": "…"}</c>, the same shape
    /// <c>DarlingWebEndpoints.ErrorResult</c> already writes, so the viewer's existing error display handles
    /// it without a new code path.</summary>
    internal static JsonObject Body(Exception exception) => BodyFor(IsStatementTimeout(exception));

    /// <summary><see cref="Body(Exception)"/>'s twin over the tool-caught sentence.</summary>
    internal static JsonObject Body(string sentence) => BodyFor(IsStatementTimeoutSentence(sentence));

    private static JsonObject BodyFor(bool isTimeout) =>
        new() { ["error"] = isTimeout ? TimeoutMessage : GenericMessage };
}
