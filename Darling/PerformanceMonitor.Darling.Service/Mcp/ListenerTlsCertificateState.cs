/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

using PerformanceMonitor.Darling.Service.Hosting;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// One network listener's live TLS certificate facts, published by its host at load and read by the worker's alert sweep (#3514). One
/// subclass per listener, so a certificate two listeners serve raises two alerts that resolve separately (#5288).
///
/// <para>It describes the served certificate, not the file: the host loads it once, so a new file on disk changes nothing until restart. It
/// is published even when refused as expired, so the worker can raise the Critical.</para>
///
/// <para>The host's refusal is carried, not re-derived (#3517): a not-yet-valid certificate is judged once at load, so a worker judging
/// <c>NotBefore</c> later would resolve an alert on a listener still unreachable. A load failure publishes a verdict too
/// (<see cref="PublishLoadRefusal"/>), because null reads as healthy.</para>
///
/// <para>One writer, one reader, one immutable record swapped atomically. Null until published, and for loopback-only or unconfigured
/// TLS.</para>
/// </summary>
public abstract class ListenerTlsCertificateState
{
    /// <summary>A listener's loaded certificate. Times are UTC (X.509 <c>NotBefore</c>/<c>NotAfter</c> are local).
    /// <see cref="RefusedNotYetValid"/> is the host's load-time verdict and stays true until it publishes again or clears
    /// (#3517). <see cref="LoadRefusal"/> is why the certificate could not load, null when it did. When it is set, the date
    /// and identity fields are blank.</summary>
    public sealed record Snapshot(
        DateTimeOffset NotBeforeUtc,
        DateTimeOffset NotAfterUtc,
        string Subject,
        string Thumbprint,
        bool RefusedNotYetValid,
        string? LoadRefusal = null);

    private volatile Snapshot? _current;
    private volatile bool _hostSettled;

    /// <summary>True once the host's listener was up, or the store's setting said it is disabled, so a null <see cref="Read"/> means
    /// "nothing to watch" and a published certificate is a served one. Before that the host has not said. Read it before
    /// <see cref="Read"/>: a certificate is always published before its listener settles.</summary>
    public bool HostSettled => _hostSettled;

    /// <summary>The owning host has decided: its listener is up, with or without a certificate, or
    /// <see cref="SettlesWhenDisabled"/> holds.</summary>
    public void MarkSettled() => _hostSettled = true;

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

    /// <summary><see cref="Clear"/> for a start that adopted a certificate but never served it (owning host only). It keeps a load refusal,
    /// a not-yet-valid refusal or an expired certificate (at or before <paramref name="nowUtc"/>): the listener is
    /// loopback-only on that verdict, and a cleared state would resolve the Critical.</summary>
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

    /// <summary>Whether a supervisor tick that runs nothing is the host's decision: only when the store says "disabled". The file's
    /// value is provisional until the worker has published the store's. Pure.</summary>
    internal static bool SettlesWhenDisabled(bool running, DarlingHostBinding.EndpointToggle toggle) =>
        !running && !toggle.Enabled && toggle.Origin == DarlingHostBinding.EndpointToggleOrigin.ControlPlane;

    /// <summary>The latest published snapshot, or null when the host has no TLS certificate to report
    /// (loopback-only, no <c>tls</c> block, a misconfigured one, or after a stop) - read by the worker as
    /// "nothing to watch".</summary>
    public Snapshot? Read() => _current;
}
