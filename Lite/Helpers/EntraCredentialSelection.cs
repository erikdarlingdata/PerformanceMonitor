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
/// Records which credential <c>DefaultAzureCredential</c> selected, from <c>Azure-Identity</c> event 13. Takes no
/// part in acquiring a token.
/// <para>ALLOWLIST on the event id: enabling <c>Informational</c> admits nearly every event, several with tenant ids,
/// accounts, exceptions or MSAL lines, and no keywords narrow it. <see cref="OnEventWritten"/>'s filter is the only
/// barrier between the log and a tenant id.</para>
/// <para>Only <see cref="EventWrittenEventArgs.Payload"/>[0] leaves this type, and only shaped like a CLR type name
/// (<see cref="EntraCredentialSelectionLog.IsCredentialTypeName"/>). Never log <c>eventData.ToString()</c>, the
/// payload collection or <see cref="EventWrittenEventArgs.Message"/>.</para>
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
/// Decides whether a captured selection is worth a log line, and writes it.
/// <para>The listener lives for one connection open: an enabled source does costly formatting on every token
/// operation, and an undisposed <see cref="EventListener"/> keeps receiving. So the instrumented sites must open the
/// first connection (<c>EntraCredentialSelectionOrderingTests</c>). Uninstrumented sites can only give a "not
/// observed" line, never a wrong one.</para>
/// <para>Only the last REPORTED name is kept, process-wide: an unchanged repeat logs at Debug, a changed one at
/// Information. SqlClient caches the credential instance, so a second connection to one tenant raises no event. The
/// line carries no server name, since the selection is not per server.</para>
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
    /// Whether a payload has the shape of a CLR type name and may be logged: the second barrier, which survives a payload
    /// reorder. A dot is required, and tenant ids, UPNs, scopes and messages fail on <c>-</c>, <c>@</c>, <c>:</c>,
    /// <c>/</c> or spaces. Generic names are rejected.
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
    /// What a selection should produce given the last report. Pure, and one return value carries level, text and new
    /// state so a caller cannot write the line and drop the state.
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
