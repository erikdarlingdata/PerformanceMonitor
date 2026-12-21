/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// One network listener's live TLS-certificate facts, published by that listener's host when it loads the certificate
/// and observed by the worker's alert sweep (#3514, #5288). The expiry belongs to the served certificate, which only the
/// host knows, not to anything on disk.
///
/// <para>One subclass per listener, each its own singleton: <see cref="WebTlsCertificateState"/> and
/// <see cref="McpTlsCertificateState"/>. Each listener makes its own fail-closed decision and has its own self-alert, so a
/// certificate both serve is published twice and the two alerts stand and resolve separately (#5288).</para>
///
/// <para>Served certificate, not the file: exposure is file-defined and restart-only, so the host loads the certificate
/// once. A fresh certificate dropped on disk without a restart leaves the old one serving, which will lapse and take the
/// listener to loopback-only. It is published even when the host refused it for lifetime (expired at start), so the
/// worker can still raise the Critical.</para>
///
/// <para>The snapshot carries the host's refusal decision, not only the dates (#3517). Expiry is the worker's to
/// derive because the certificate lapses while the process runs. Not-yet-valid is judged once, at load: the host refused
/// and bound loopback-only until the next start, so a worker re-deriving from <c>NotBefore</c> would call the listener
/// healthy once the clock crossed the date and resolve an alert about a listener still unreachable. The host says what it
/// decided (<see cref="Snapshot.RefusedNotYetValid"/>) and the worker repeats it.</para>
///
/// <para>One writer (the host's start path), one reader (the worker's sweep), and the state is one immutable record
/// reference swapped atomically. Null until the host publishes. Loopback-only installs and an unconfigured or
/// misconfigured <c>tls</c> block leave it null, which the worker reads as "no LAN TLS certificate to watch".</para>
///
/// <para>A load failure publishes a verdict instead of clearing, because null reads as healthy (a stopped listener, no
/// TLS) and resolves a standing expiry alert. A certificate that cannot be loaded (a changed password, a mismatched key)
/// leaves the listener loopback-only, so the host says so (<see cref="PublishLoadRefusal"/>) and the worker repeats it,
/// as for <see cref="Snapshot.RefusedNotYetValid"/>.</para>
/// </summary>
public abstract class ListenerTlsCertificateState
{
    /// <summary>A published snapshot of one listener's loaded TLS certificate. <see cref="NotBeforeUtc"/> and
    /// <see cref="NotAfterUtc"/> are normalized to UTC by the publisher (X.509 <c>NotBefore</c> and <c>NotAfter</c> are
    /// local times). <see cref="RefusedNotYetValid"/> is the host's load-time verdict that the certificate's window had
    /// not opened, so it declined to serve it and the listener is loopback-only (#3517). It stays true until the host
    /// publishes again or clears. <see cref="LoadRefusal"/> is the reason the configured certificate could not be loaded
    /// at all (a wrong password, a mismatched key, an unreadable file), null when it loaded. The date and identity fields
    /// of such a snapshot are blank and mean nothing.</summary>
    public sealed record Snapshot(
        DateTimeOffset NotBeforeUtc,
        DateTimeOffset NotAfterUtc,
        string Subject,
        string Thumbprint,
        bool RefusedNotYetValid,
        string? LoadRefusal = null);

    private volatile Snapshot? _current;

    /// <summary>Publishes the loaded certificate's facts (the owning host only, at start; also for a certificate
    /// the host loaded and then refused for lifetime, so an expired-at-start certificate still surfaces and a
    /// not-yet-valid one is reported as the refusal it was, #3517).</summary>
    public void Publish(
        DateTimeOffset notBeforeUtc, DateTimeOffset notAfterUtc, string subject, string thumbprint, bool refusedNotYetValid) =>
        _current = new Snapshot(notBeforeUtc, notAfterUtc, subject ?? string.Empty, thumbprint ?? string.Empty, refusedNotYetValid);

    /// <summary>Publishes the host's verdict that the configured certificate could not be loaded (the owning host only,
    /// at start), replacing any earlier snapshot. The listener is loopback-only, and the worker raises the Critical
    /// self-alert instead of reading no certificate as healthy. <paramref name="reason"/> is the loader's message, which
    /// the worker sanitizes and caps for the alert text.</summary>
    public void PublishLoadRefusal(string reason) =>
        _current = new Snapshot(default, default, string.Empty, string.Empty, RefusedNotYetValid: false, reason ?? string.Empty);

    /// <summary>Clears the snapshot back to "nothing to watch" (the owning host only) when the host stops serving TLS: a
    /// runtime disable, including one that finds the listener not running after a failed start
    /// (<see cref="ReleasesWhenDisabled"/>). A failed start clears through <see cref="ClearUnlessRefusal"/>. A
    /// certificate that cannot be loaded is not a clear, see <see cref="PublishLoadRefusal"/>. Without this the worker
    /// keeps re-firing the expiry alert about a certificate nothing serves (#3514). A port-change rebind runs Stop and
    /// Start in one supervisor tick and re-publishes before the next sweep, so no resolution flickers.</summary>
    public void Clear() => _current = null;

    /// <summary>The failed start's counterpart of <see cref="Clear"/> (the owning host only), for a start that adopted a
    /// certificate and stopped short of serving it (port in use, store credential not ready). It withdraws the facts of a
    /// usable certificate so the worker stops alerting about one nothing serves. It keeps a refusal: a load refusal, a
    /// not-yet-valid refusal or an expired certificate (<see cref="Snapshot.NotAfterUtc"/> at or before
    /// <paramref name="nowUtc"/>), because the listener is loopback-only on that verdict and a cleared state reads as the
    /// healthy "no certificate to watch", which would resolve the Critical. The verdict stays until a successful load
    /// publishes over it or the listener stops (<see cref="Clear"/>).</summary>
    public void ClearUnlessRefusal(DateTimeOffset nowUtc)
    {
        var current = _current;
        if (current is null || current.LoadRefusal is not null || current.RefusedNotYetValid || current.NotAfterUtc <= nowUtc)
        {
            return;
        }

        _current = null;
    }

    /// <summary>Whether a supervisor tick releases the certificate state of a listener that is not running and is
    /// disabled. A failed start keeps a refusal or expired verdict (<see cref="ClearUnlessRefusal"/>), and a runtime
    /// disable after it finds nothing running, so no stop runs and the verdict would hold the worker's alert open. The
    /// release is the one a stop makes (<see cref="Clear"/>), once per transition to disabled:
    /// <paramref name="lastEnabled"/> is the previous tick's flag (null on the first tick). A running listener is left to
    /// the stop the supervisor runs. Pure.</summary>
    internal static bool ReleasesWhenDisabled(bool running, bool enabled, bool? lastEnabled) =>
        !running && !enabled && lastEnabled != false;

    /// <summary>The latest published snapshot, or null when the host has no TLS certificate to report
    /// (loopback-only, no <c>tls</c> block, a misconfigured one, or after a stop) - read by the worker as
    /// "nothing to watch".</summary>
    public Snapshot? Read() => _current;
}
