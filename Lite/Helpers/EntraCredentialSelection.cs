/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Diagnostics.Tracing;
using System.Threading;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Helpers;

/// <summary>
/// Captures which credential <c>DefaultAzureCredential</c> selected, by listening to the one <c>Azure-Identity</c> event that says so
/// (event id 13, <c>Informational</c>, one <c>string credentialType</c> parameter, raised right after it picks a source in Azure.Identity 1.18.0).
/// Observability only: it takes no part in acquiring a token.
///
/// <para>The filter is an ALLOWLIST on the event id. Event 13 is <c>Informational</c> and
/// <see cref="EventListener.EnableEvents(EventSource, EventLevel)"/> admits every event at or above the requested severity, which delivers nearly all of
/// the source's events. Several carry tenant ids, account details, formatted exceptions, MSAL log lines or scopes. The source declares no <c>Keywords</c>,
/// so neither level nor keyword can narrow it, and <see cref="OnEventWritten"/>'s filter is the only barrier between this app's log and a tenant id.
/// A denylist fails when a future <c>Azure.Identity</c> adds an event, an allowlist does not.</para>
///
/// <para>Only <see cref="EventWrittenEventArgs.Payload"/>[0] leaves this type, and only when it has the shape of a CLR type name
/// (<see cref="EntraCredentialSelectionLog.IsCredentialTypeName"/>). Never <c>eventData.ToString()</c>, the payload collection or the formatted
/// <see cref="EventWrittenEventArgs.Message"/>.</para>
/// </summary>
internal sealed class EntraCredentialSelectionListener : EventListener
{
    /// <summary>
    /// <c>Azure.Identity</c> 1.18.0, <c>AzureIdentityEventSource.cs:18</c>. Matched
    /// <see cref="StringComparison.Ordinal"/>: this is a wire identifier, not display text.
    /// </summary>
    internal const string AzureIdentitySourceName = "Azure-Identity";

    /// <summary>
    /// <c>Azure.Identity</c> 1.18.0, <c>AzureIdentityEventSource.cs:34</c>
    /// (<c>DefaultAzureCredentialCredentialSelectedEvent</c>). The whole allowlist.
    /// </summary>
    internal const int CredentialSelectedEventId = 13;

    /* Both values the OnEventSourceCreated callback needs are const, and that is the mitigation for
       the classic EventListener bug rather than an accident of style. EventListener's BASE
       CONSTRUCTOR calls OnEventSourceCreated for every EventSource that already exists in the
       process - and a C# derived-class constructor BODY runs after the base constructor, so a source
       name or event id assigned there is still null/0 when that callback fires. The symptom is not an
       exception: the listener simply never enables the source and silently observes nothing forever.
       Azure-Identity is a lazily-created singleton, so whether it pre-exists depends on whether
       anything has touched Azure.Identity yet - which makes this a bug that appears and disappears
       with unrelated ordering. Nothing on this type is assigned in a constructor, there is no
       constructor, and EntraCredentialSelectionListenerTests constructs the listener AFTER forcing
       the source to exist, which is the path that goes through the base constructor. */

    private volatile string? _selected;
    private volatile bool _rejectedPayload;

    /// <summary>
    /// The credential type name event 13 reported, or null if it has not arrived (or arrived in a
    /// shape this type declines to forward — see <see cref="RejectedPayload"/>).
    /// </summary>
    internal string? SelectedCredentialType => _selected;

    /// <summary>
    /// True when event 13 arrived but its first payload slot was not something this type will log. Separate from "nothing arrived",
    /// so a payload change is a visible signal. The refused value is never retained.
    /// </summary>
    internal bool RejectedPayload => _rejectedPayload;

    /// <inheritdoc/>
    protected override void OnEventSourceCreated(EventSource eventSource)
    {
        if (eventSource is null ||
            !string.Equals(eventSource.Name, AzureIdentitySourceName, StringComparison.Ordinal))
        {
            return;
        }

        /* Informational is not a choice - it is the lowest level that delivers event 13, because
           event 13 is itself Informational. See this type's remarks for what else that admits and
           why OnEventWritten's allowlist, not this level, is the barrier. */
        EnableEvents(eventSource, EventLevel.Informational);
    }

    /// <inheritdoc/>
    protected override void OnEventWritten(EventWrittenEventArgs eventData)
    {
        /* A conjunction, so neither half alone can admit an event. The id is the allowlist; the
           source name means an id-13 collision from some other source this listener never enabled
           still cannot reach the log. */
        if (eventData is null ||
            eventData.EventId != CredentialSelectedEventId ||
            !string.Equals(eventData.EventSource?.Name, AzureIdentitySourceName, StringComparison.Ordinal))
        {
            return;
        }

        var payload = eventData.Payload;
        var credentialType = payload is { Count: > 0 } ? payload[0] as string : null;

        /* Payload[0] only, and only if it looks like a type name. Both halves are load-bearing: the
           index is what keeps a future second parameter out of the log, and the shape check is what
           keeps a REORDERED first parameter out of it. A tenant id, a UPN, a scope URL and an
           exception message each fail the shape check on a character a type name cannot contain. */
        if (EntraCredentialSelectionLog.IsCredentialTypeName(credentialType))
        {
            _selected = credentialType;
        }
        else
        {
            _rejectedPayload = true;
        }
    }
}

/// <summary>
/// Decides whether a captured credential selection is worth a log line, and writes it.
///
/// <para>The listener's window is one connection open, not the process. While the source is enabled, <c>Azure.Identity</c> does the formatting work
/// its <c>IsEnabled(…)</c> guards otherwise skip (scope arrays, rendered exceptions), and a monitoring tool would pay that on every token operation
/// to learn a fact reported once. So <see cref="Begin"/> runs immediately before the open and the listener is disposed immediately after it
/// (an undisposed <see cref="EventListener"/> keeps receiving events).
/// An event raised outside the window is missed, so the instrumented sites must be the first to open a connection:
/// <c>CollectionBackgroundService.ExecuteAsync</c> runs <c>ServerManager.CheckAllConnectionsAsync</c> BEFORE <c>RemoteCollectorService.RunDueCollectorsAsync</c>
/// on every cycle, and the interactive first-touch paths (the connection dialog's Test button, <c>MainWindow</c>'s retry) go through an instrumented open.
/// <c>EntraCredentialSelectionOrderingTests</c> pins that ordering.</para>
///
/// <para>Other <c>SqlConnection</c> sites (bulk-add dialog, excluded-databases dialog, a server tab's ad-hoc reads, the plan fetcher) are not instrumented.
/// One driven inside the background service's startup delay could acquire the first token, which gives a <see cref="LogLevel.Debug"/> "not observed" line
/// and not a wrong one.</para>
///
/// <para>Only the last REPORTED name outlives the attempt (<see cref="s_lastReported"/>), so an unchanged repeat logs at <see cref="LogLevel.Debug"/>
/// and not <see cref="LogLevel.Information"/>. It is process-wide although the driver keys its credential cache on authority, scope, audience and
/// client id, so servers in different tenants raise their own event. Both collapse when they select the same TYPE, since the type name is all that is recorded.
/// A CHANGED name still reports at <see cref="LogLevel.Information"/>, because the driver clears its credential cache and a different source can win later.</para>
///
/// <para>It reports at most once in practice. <c>DefaultAzureCredential</c> raises event 13 only while it has no cached credential, and SqlClient caches the
/// <c>DefaultAzureCredential</c> INSTANCE in a static map keyed by authority, scope, audience and client id (<c>Microsoft.Data.SqlClient.Extensions.Azure</c> 7.0.2).
/// A second connection to the same tenant reports nothing, and a <see cref="LogLevel.Debug"/> line says so, so an empty result is not mistaken for "nothing happened".</para>
///
/// <para>The line carries no server name: the selection is scoped to the process and the driver's cache key, not a server
/// (environment variables, an <c>az login</c> session and machine identity are not per-server),
/// and a later connection to another server in the same tenant reports nothing while using the same credential.</para>
/// </summary>
internal static class EntraCredentialSelectionLog
{
    /// <summary>The <c>AppLogger</c> source column for these lines.</summary>
    internal const string LogSource = "EntraCredential";

    /// <summary>
    /// The longest value forwarded as a credential type name: a bound on what an unexpected payload could put in the log.
    /// </summary>
    internal const int MaxCredentialTypeNameLength = 256;

    /* Not volatile: every read goes through Volatile.Read and every write through
       Interlocked.Exchange, and a volatile field cannot be passed by ref to either. */
    private static string? s_lastReported;

    /// <summary>
    /// A listener for a connection about to be opened with <see cref="SqlAuthenticationMethod.ActiveDirectoryDefault"/>
    /// (what <see cref="PerformanceMonitor.Common.AuthenticationTypes.EntraDefaultCredential"/> maps to, the only mode whose token comes from a
    /// <c>DefaultAzureCredential</c>), or <c>null</c> for every other mode, so no other mode enables the source or pays for it.
    /// Keyed off the BUILDER and not the app's mode string, so the gate cannot disagree with the connection string the driver acts on.
    /// </summary>
    internal static EntraCredentialSelectionListener? Begin(SqlConnectionStringBuilder? builder) =>
        builder?.Authentication == SqlAuthenticationMethod.ActiveDirectoryDefault
            ? new EntraCredentialSelectionListener()
            : null;

    /// <summary>
    /// Whether a captured payload has the shape of a CLR type name, and may therefore be logged.
    ///
    /// <para>The second barrier, which survives a payload REORDER: the allowlist in <see cref="EntraCredentialSelectionListener.OnEventWritten"/>
    /// guarantees the event is 13, and this guarantees the value taken from it is not something else. Sibling payloads fail on a character a
    /// namespace-qualified type name cannot contain: a tenant id has <c>-</c>, a UPN has <c>@</c>, a scope has <c>:</c> and <c>/</c>,
    /// an exception message and an MSAL log line have spaces. A dot is required, so a bare word is not a type name.</para>
    ///
    /// <para>Generic type names (<c>`1[[…]]</c>) are rejected too. No <c>Azure.Identity</c> credential type is generic,
    /// and a rejection only costs a <see cref="LogLevel.Debug"/> line.</para>
    /// </summary>
    internal static bool IsCredentialTypeName(string? value)
    {
        if (string.IsNullOrEmpty(value) || value.Length > MaxCredentialTypeNameLength)
        {
            return false;
        }

        foreach (var c in value)
        {
            if (!char.IsAsciiLetterOrDigit(c) && c != '.' && c != '_' && c != '+')
            {
                return false;
            }
        }

        return value.Contains('.', StringComparison.Ordinal) && value[0] != '.' && value[^1] != '.';
    }

    /// <summary>
    /// What a captured (or absent, or declined) selection should produce, given what was last reported. Pure: the caller passes the previous state
    /// and persists the returned one, and one return value carries level, text and new state so a caller cannot write the line and drop the state.
    /// </summary>
    /// <param name="credentialTypeName">
    /// <see cref="EntraCredentialSelectionListener.SelectedCredentialType"/>.
    /// </param>
    /// <param name="rejectedPayload">
    /// <see cref="EntraCredentialSelectionListener.RejectedPayload"/>.
    /// </param>
    /// <param name="lastReported">The last name reported at <see cref="LogLevel.Information"/>.</param>
    internal static EntraCredentialSelectionLine Decide(
        string? credentialTypeName,
        bool rejectedPayload,
        string? lastReported)
    {
        if (!IsCredentialTypeName(credentialTypeName))
        {
            /* Re-checked here rather than trusted from the listener, so this function's answer does
               not depend on which of two types applied the rule. The declined value is NOT in the
               message - naming it would be the leak the check exists to prevent. */
            return rejectedPayload
                ? new EntraCredentialSelectionLine(
                    LogLevel.Debug,
                    "DefaultAzureCredential reported a credential selection whose payload was not a "
                        + "type name, so it was not logged. Azure.Identity's event 13 payload may have "
                        + "changed shape.",
                    Reported: null)
                : new EntraCredentialSelectionLine(
                    LogLevel.Debug,
                    "DefaultAzureCredential did not report which credential it selected on this "
                        + "connection. Expected on any connection but the first: Azure.Identity "
                        + "raises that event once per credential instance, and SqlClient caches the "
                        + "instance for the process.",
                    Reported: null);
        }

        return string.Equals(credentialTypeName, lastReported, StringComparison.Ordinal)
            ? new EntraCredentialSelectionLine(
                LogLevel.Debug,
                $"DefaultAzureCredential selected {credentialTypeName} (unchanged).",
                Reported: null)
            : new EntraCredentialSelectionLine(
                LogLevel.Information,
                $"DefaultAzureCredential selected {credentialTypeName}.",
                Reported: credentialTypeName);
    }

    /// <summary>
    /// Reads the listener and writes the line. A no-op for a <c>null</c> listener.
    ///
    /// <para>Called from a <c>finally</c> at both call sites, so it must not throw. It does no I/O (<see cref="Decide"/> is pure and
    /// <see cref="AppLogger"/> enqueues into a buffer). There is no blanket <c>catch</c>, which would make this feature silently dead the moment it broke.</para>
    /// </summary>
    internal static void Report(EntraCredentialSelectionListener? listener)
    {
        if (listener is null)
        {
            return;
        }

        var captured = listener.SelectedCredentialType;
        var line = Decide(captured, listener.RejectedPayload, Volatile.Read(ref s_lastReported));

        if (line.Reported is not null)
        {
            /* Claimed atomically, because a read-then-write pair does not dedupe here.
               CheckAllConnectionsAsync checks servers concurrently, and one raised event is delivered
               to EVERY attached listener - so two concurrent first connections capture the SAME name
               and, reading before either writes, both decide they are the first and both log at
               Information. Interlocked.Exchange hands exactly one caller a previous value different
               from what it is claiming; anyone else gets its own name back and re-decides against it.
               The correctness of that rests on the exchange being atomic, not on a test: the race is
               not reproducible on demand, and the sequential form of the same path is pinned. */
            var previous = Interlocked.Exchange(ref s_lastReported, line.Reported);

            if (string.Equals(previous, line.Reported, StringComparison.Ordinal))
            {
                line = Decide(captured, listener.RejectedPayload, previous);
            }
        }

        if (line.Level == LogLevel.Information)
        {
            AppLogger.Info(LogSource, line.Message);
        }
        else
        {
            AppLogger.Debug(LogSource, line.Message);
        }
    }

    /// <summary>
    /// Forgets the last reported name, so a test can exercise the first-observation arm. Never
    /// called by the app.
    /// </summary>
    internal static void ResetForTests() => s_lastReported = null;
}

/// <summary>
/// One log line: its level, its text, and the name to remember as reported (null when nothing should be remembered). A record struct so the three travel together.
/// </summary>
internal readonly record struct EntraCredentialSelectionLine(
    LogLevel Level,
    string Message,
    string? Reported);
