/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Net;
using System.Runtime.Versioning;
using System.Security.Authentication;
using System.Security.Cryptography.X509Certificates;
using Microsoft.AspNetCore.Server.Kestrel.Https;
using Microsoft.Extensions.Logging;
using PerformanceMonitor.Darling.Service.Mcp;

namespace PerformanceMonitor.Darling.Service.Hosting;

/// <summary>
/// The words that differ between the two network listeners' TLS log lines (#5288).
/// </summary>
/// <param name="Section">The <c>darling.json</c> section owning the listener, <c>"web"</c> or <c>"mcp"</c>.</param>
/// <param name="Surface">The listener's name at the head of a sentence.</param>
/// <param name="Endpoint">The listener's name in the middle of a sentence.</param>
/// <param name="Client">What connects to the listener.</param>
/// <param name="Reach">The verb for how a client gets to it.</param>
/// <param name="RefusalTail">How a refusal ends: web and MCP bind loopback-only, the metrics port binds nothing.</param>
/// <param name="CleartextLead">The cleartext warning's opening clause, naming what crosses the segment.</param>
/// <param name="HasHostGuard">True when the Host header is checked against an allowlist, so a certificate with no IP SAN
/// never matches. False for the metrics port, which a scraper reaches by any name.</param>
internal sealed record ListenerTlsLabels(
    string Section,
    string Surface,
    string Endpoint,
    string Client,
    string Reach,
    string RefusalTail,
    string CleartextLead,
    bool HasHostGuard)
{
    /// <summary>The web dashboard's words, exactly as the web host's own TLS block logged them (#2562).</summary>
    internal static ListenerTlsLabels Web { get; } = new(
        Section: "web",
        Surface: "Web dashboard",
        Endpoint: "dashboard",
        Client: "browser",
        Reach: "browse",
        RefusalTail: "binding loopback-only",
        CleartextLead: "Web dashboard is LAN-exposed WITHOUT TLS — the access token and its session cookie cross the segment in the clear",
        HasHostGuard: true);

    /// <summary>The MCP endpoint's words (#5288).</summary>
    internal static ListenerTlsLabels Mcp { get; } = new(
        Section: "mcp",
        Surface: "MCP server",
        Endpoint: "MCP endpoint",
        Client: "client",
        Reach: "connect",
        RefusalTail: "binding loopback-only",
        CleartextLead: "MCP server is LAN-exposed WITHOUT TLS: the bearer token and every tool result cross the segment in the clear",
        HasHostGuard: true);

    /// <summary>
    /// The metrics port's words (#9326). It serves the web certificate, so <see cref="Section"/> stays <c>"web"</c>. The cleartext
    /// lead is never logged: the host skips <see cref="DarlingListenerTls.Resolve"/> when the block is not set and warns itself.
    /// </summary>
    internal static ListenerTlsLabels Metrics { get; } = new(
        Section: "web",
        Surface: "Metrics port",
        Endpoint: "metrics port",
        Client: "scraper",
        Reach: "scrape",
        RefusalTail: "the metrics port stays off",
        CleartextLead: "Metrics port is bound off loopback WITHOUT TLS: the token in the Authorization header crosses the network in the clear",
        HasHostGuard: false);
}

/// <summary>
/// What <see cref="DarlingListenerTls.Resolve"/> decided. Kestrel serves HTTPS only when handed a certificate (#5288), so
/// configured TLS with no certificate must never expose. It exposes without one only for
/// <see cref="DarlingWebTls.TlsShape.NotConfigured"/>. The caller owns a returned certificate.
/// </summary>
/// <param name="Expose">Whether the listener may bind its LAN address. False means loopback-only.</param>
/// <param name="Certificate">The certificate the network listener presents, or null.</param>
/// <param name="Shape">What the block asked for.</param>
internal readonly record struct ListenerTlsOutcome(
    bool Expose,
    DarlingWebTls.LoadedCertificate? Certificate,
    DarlingWebTls.TlsShape Shape)
{
    /// <summary>
    /// True when the outcome would expose a configured TLS block with no certificate. <see cref="DarlingListenerTls.Resolve"/>
    /// never produces it, but hosts check anyway because being wrong means plain HTTP on the LAN.
    /// </summary>
    internal bool ExposesWithoutItsCertificate
        => Expose && Certificate is null && Shape != DarlingWebTls.TlsShape.NotConfigured;
}

/// <summary>
/// The TLS start path both listeners share (#2562, #3514, #3517, #5288), one copy so neither stops failing closed. It is
/// outside <see cref="DarlingHostBinding.ResolveBind"/> because loading a certificate reads files and a clock.
/// </summary>
internal static class DarlingListenerTls
{
    /// <summary>
    /// Decides whether, and with what certificate, the listener may expose itself. A configured block that fails refuses
    /// (loopback-only). The certificate's facts reach the alert sweep before the lifetime verdict, so a refused one still
    /// raises a Critical self-alert (#3514, #3517).
    /// </summary>
    /// <param name="logger">Where the log lines go.</param>
    /// <param name="certState">This listener's own singleton, so a web restart can never resolve an MCP alert.</param>
    /// <param name="labels">The words that differ per listener.</param>
    /// <param name="tls">The listener's <c>tls</c> block, or null.</param>
    /// <param name="listenIp">The LAN address to bind. A wildcard skips the iPAddress SAN check.</param>
    /// <param name="port">The listener's port, for the name-mismatch text.</param>
    /// <param name="hostName">The DNS name the Host guard admits, or null. A certificate naming it passes without an IP SAN.</param>
    internal static ListenerTlsOutcome Resolve(
        ILogger logger,
        ListenerTlsCertificateState certState,
        ListenerTlsLabels labels,
        WebTlsConfig? tls,
        IPAddress listenIp,
        int port,
        string? hostName)
    {
        ArgumentNullException.ThrowIfNull(logger);
        ArgumentNullException.ThrowIfNull(certState);
        ArgumentNullException.ThrowIfNull(labels);
        ArgumentNullException.ThrowIfNull(listenIp);

        var plan = DarlingWebTls.Describe(tls, labels.Section);
        switch (plan.Shape)
        {
            case DarlingWebTls.TlsShape.NotConfigured:
                /* The pre-#2562 behaviour, still the default, and still the only thing a plain-HTTP
                   reverse proxy in front of the port needs. Warn every start: the credential and what it
                   protects are readable by anything on the segment, and that is easy not to notice
                   precisely because the listener works perfectly. The one shape that exposes with no
                   certificate. */
                logger.LogWarning("{Warning}", CleartextWarning(labels));
                return new ListenerTlsOutcome(Expose: true, Certificate: null, plan.Shape);

            case DarlingWebTls.TlsShape.Invalid:
                logger.LogCritical(
                    "{Surface} TLS is misconfigured ({Problem}) — refusing to expose; {RefusalTail}.",
                    labels.Surface, plan.Problem, labels.RefusalTail);
                return new ListenerTlsOutcome(Expose: false, Certificate: null, plan.Shape);

            default:
                return LoadAndJudge(logger, certState, labels, tls!, plan, listenIp, port, hostName);
        }
    }

    /// <summary>The Pfx, Pem and Store arms of <see cref="Resolve"/>: load, publish, judge the lifetime, warn, hand back.</summary>
    private static ListenerTlsOutcome LoadAndJudge(
        ILogger logger,
        ListenerTlsCertificateState certState,
        ListenerTlsLabels labels,
        WebTlsConfig tls,
        DarlingWebTls.TlsPlan plan,
        IPAddress listenIp,
        int port,
        string? hostName)
    {
        /* The local this method owns until it returns. Null again once it has been disposed or handed back,
           so the catch below can never release a certificate twice. */
        DarlingWebTls.LoadedCertificate? loaded = null;
        try
        {
            /* #5288: a literal PKCS#12 password in darling.json is readable by every interactive user, so it is
               named BEFORE the load (a load that then fails on a wrong password still carries the nudge). The
               DPAPI slot and a file:/env: reference are the supported shapes and do not warn, and only the
               PKCS#12 form reads the password at all: beside a PEM pair a stray password is the plan's own
               warning below. */
            if (plan.Shape == DarlingWebTls.TlsShape.Pfx && UsesPlaintextPfxPassword(tls))
            {
                logger.LogWarning("{Surface} TLS: {Warning}", labels.Surface, PlaintextPfxPasswordWarning(labels));
            }

            /* #5288: the private key is what makes the endpoint this endpoint, and a key file kept in a folder that
               inherits read for BUILTIN\Users can be read by every local account. The file is named BEFORE the load,
               not after it: a key that fails to load (a pair that does not match, an encrypted key, a wrong PFX
               password) leaves the same readable file on disk, and a warning that waited for a successful load would
               never name it. On Windows only, where the ACL this reads exists. A warning, not a refusal: the fix is
               one icacls line, and the load below decides whether the listener serves. The store form (#7718)
               has no file, so it adds none: its key lives under the machine key store's own ACL. */
            if (OperatingSystem.IsWindows() && plan.Shape != DarlingWebTls.TlsShape.Store)
            {
                WarnWhenKeyFileIsReadableByUsers(logger, labels, tls, plan.Shape);
            }

            loaded = DarlingWebTls.Load(tls, plan.Shape, labels.Section);
            var certificate = loaded.Value.Leaf;

            /* #7865: the store form served an older certificate because the newest one's key cannot be opened.
               Loud and once: the listener is up, so nothing else would tell the operator the renewal is waiting. */
            if (loaded.Value.FallbackNote is { } fallbackNote)
            {
                logger.LogWarning("{Surface} TLS: {Warning}", labels.Surface, fallbackNote);
            }

            if (plan.Warning is not null)
            {
                logger.LogWarning("{Surface} TLS: {Warning}", labels.Surface, plan.Warning);
            }

            /* Lifetime is checked BEFORE the listener is built, not left to the handshake: an
               expired certificate takes the listener down either way, and this is the only
               place the reason reaches an operator's log.

               ToUniversalTime() is not decoration: X509Certificate2.NotBefore/NotAfter return
               LOCAL DateTimes, and while the implicit DateTime->DateTimeOffset conversion does
               carry the local offset and would compare correctly, it reads as a UTC value to
               everyone who follows. Convert where the trap is, not where it detonates. */
            var notBeforeUtc = new DateTimeOffset(certificate.NotBefore.ToUniversalTime());
            var notAfterUtc = new DateTimeOffset(certificate.NotAfter.ToUniversalTime());
            var lifetime = DarlingWebTls.CheckLifetime(notBeforeUtc, notAfterUtc, DateTimeOffset.UtcNow);

            /* #3514: publish the served certificate's facts to the worker's alert sweep BEFORE
               acting on the lifetime verdict, so a certificate the host is about to refuse still
               reaches the operator as a Critical self-alert, not only a log line. An expired one
               needs nothing but its NotAfter — the worker reads the lapse off the clock, as it
               must for a certificate that lapses mid-run. A NOT-YET-VALID one (#3517) needs the
               VERDICT carried: this host decided once, here, and stays loopback-only on that
               decision until its next start, whatever the clock does afterwards. A worker left
               to re-derive it from NotBefore would call the listener healthy the moment the
               date passed — while it is still unreachable. */
            certState.Publish(
                notBeforeUtc,
                notAfterUtc,
                certificate.Subject,
                certificate.Thumbprint,
                refusedNotYetValid: lifetime.Status == DarlingWebTls.LifetimeStatus.NotYetValid);

            if (lifetime.Refusal is not null)
            {
                loaded.Value.Dispose();
                loaded = null;
                logger.LogCritical(
                    "{Surface} TLS certificate cannot be used ({Refusal}) — refusing to expose; {RefusalTail}.",
                    labels.Surface, lifetime.Refusal, labels.RefusalTail);
                return new ListenerTlsOutcome(Expose: false, Certificate: null, plan.Shape);
            }

            /* A warning, not a refusal: the listener genuinely works after a click-through, and taking
               it down over a name mismatch would be a worse outcome than saying so. Runs inside the try
               on purpose: the SAN reader re-materializes an extension from raw DER and can throw on a
               malformed one, and a throw there must land in the catch below holding the certificate. */
            if (labels.HasHostGuard && SanWarning(labels, certificate, listenIp, port, hostName) is { } sanWarning)
            {
                logger.LogWarning("{Warning}", sanWarning);
            }

            var expiry = DarlingWebTls.ExpiryWarning(
                certificate.NotAfter.ToUniversalTime(), DateTimeOffset.UtcNow);
            if (expiry is not null)
            {
                logger.LogWarning(
                    "{Surface} TLS certificate {Expiry} — subject {Subject}, thumbprint {Thumbprint}. "
                    + "The {Endpoint} stops serving when it lapses; renew it before then.",
                    labels.Surface, expiry, certificate.Subject, certificate.Thumbprint, labels.Endpoint);
            }
            else
            {
                logger.LogInformation(
                    "{Surface} TLS certificate loaded — subject {Subject}, thumbprint {Thumbprint}, expires {NotAfter:u}.",
                    labels.Surface, certificate.Subject, certificate.Thumbprint, certificate.NotAfter.ToUniversalTime());
            }

            /* The ONLY path that hands a certificate back: ownership passes to the caller here. */
            var handedBack = loaded;
            loaded = null;
            return new ListenerTlsOutcome(Expose: true, Certificate: handedBack, plan.Shape);
        }
        catch (Exception ex)
        {
            /* Release whatever was already loaded. Everything after the load still runs inside this try (the
               SAN reader, the expiry logging), and a throw there lands here holding a certificate the listener
               will never use. This degrade RETURNS a refusal rather than throwing, so the host's own outer
               catch and its failed-start cleanup never see the certificate. Without this line the "every bail
               path releases the key" claim is false. */
            loaded?.Dispose();
            loaded = null;

            /* #3514 follow-up: this degrade may have published the certificate at load but is about to serve
               loopback-only, so that advertisement is replaced, not left standing. What replaces it is the host's
               verdict that the certificate could not be loaded (#5288): a cleared state reads as "no certificate
               to watch", which is healthy, and would resolve a standing expiry alert while the listener is down. */
            certState.PublishLoadRefusal(ex.Message);

            logger.LogCritical(ex, 
                "{Surface} TLS certificate could not be loaded ({Message}) — refusing to expose; {RefusalTail}.",
                labels.Surface, ex.Message, labels.RefusalTail);
            return new ListenerTlsOutcome(Expose: false, Certificate: null, plan.Shape);
        }
    }

    /// <summary>
    /// Warns when ordinary users can read the private-key file. Called before the load so a key that fails to load is still
    /// named.
    /// </summary>
    [SupportedOSPlatform("windows")]
    private static void WarnWhenKeyFileIsReadableByUsers(
        ILogger logger,
        ListenerTlsLabels labels,
        WebTlsConfig tls,
        DarlingWebTls.TlsShape shape)
    {
        /* Trimmed exactly as the loader trims it, so this reads the file the loader read. */
        var path = (shape == DarlingWebTls.TlsShape.Pfx ? tls.PfxPath : tls.KeyPath)?.Trim();
        if (string.IsNullOrEmpty(path) || path.IndexOfAny(System.IO.Path.GetInvalidPathChars()) >= 0
            || !DarlingFileSecurity.IsReadableByOrdinaryUsers(path))
        {
            return;
        }

        logger.LogWarning(
            "{Surface} TLS: {Warning}",
            labels.Surface,
            KeyFileReadableWarning(
                shape,
                path,
                DarlingFileSecurity.DescribeOwnerAndExposure(path),
                DarlingFileSecurity.ServiceAccountDisplayName));
    }

    /// <summary>
    /// The warning for a key file ordinary users can read, with the <c>icacls</c> line that restricts it. Pure.
    /// </summary>
    /// <param name="shape">The PKCS#12 bundle for <see cref="DarlingWebTls.TlsShape.Pfx"/>, else the PEM key.</param>
    /// <param name="path">The file, as the loader read it.</param>
    /// <param name="detail">The owner-and-exposure parenthetical (<c>DarlingFileSecurity.DescribeOwnerAndExposure</c>), or empty.</param>
    /// <param name="account">The service account, which the <c>icacls</c> line grants read.</param>
    [SupportedOSPlatform("windows")]
    internal static string KeyFileReadableWarning(DarlingWebTls.TlsShape shape, string path, string detail, string account)
    {
        var what = shape == DarlingWebTls.TlsShape.Pfx ? "PKCS#12 bundle" : "private key file";

        return $"the {what} {path} is readable by ordinary users{detail}. Only SYSTEM, Administrators and the service "
            + $"account should be able to read it. Restrict it with: icacls \"{path}\" /inheritance:r /grant:r "
            + $"\"NT AUTHORITY\\SYSTEM:(F)\" \"BUILTIN\\Administrators:(F)\" \"{account}:(R)\" "
            + DarlingFileSecurity.RemoveOrdinaryUserGrantsArgument;
    }

    /// <summary>
    /// True when the PKCS#12 password is a literal in the config (not <c>env:</c>/<c>file:</c>, and no DPAPI
    /// <c>encryptedPfxPassword</c>, which <see cref="WebTlsConfig.ResolvePfxPassword"/> prefers). Reads no secret.
    /// </summary>
    private static bool UsesPlaintextPfxPassword(WebTlsConfig tls)
        => !string.IsNullOrWhiteSpace(tls.PfxPassword)
           && string.IsNullOrWhiteSpace(tls.EncryptedPfxPassword)
           && !DarlingSecretSource.IsReference(tls.PfxPassword);

    /// <summary>
    /// The warning for a PKCS#12 password written as a literal in <c>darling.json</c>. It names the setting for the
    /// listener's section and the two supported shapes. PURE.
    /// </summary>
    internal static string PlaintextPfxPasswordWarning(ListenerTlsLabels labels)
    {
        ArgumentNullException.ThrowIfNull(labels);

        return $"{labels.Section}.network.tls.pfxPassword is set in plaintext (dev convenience). "
            + "Prefer encryptedPfxPassword (--encrypt-password) or a file:/env: reference.";
    }

    /// <summary>
    /// The warning for a listener exposed in plain HTTP because no <c>tls</c> block is set: the credential crosses the segment in
    /// the clear, and the CIDR list bounds only who can route to the port. Pure.
    /// </summary>
    internal static string CleartextWarning(ListenerTlsLabels labels)
    {
        ArgumentNullException.ThrowIfNull(labels);

        return $"{labels.CleartextLead}, and {labels.Section}.network.allowFrom bounds only who can route to the port. "
            + $"Configure {labels.Section}.network.tls (a PKCS#12 bundle or a PEM pair), or front the port with a "
            + "TLS-terminating reverse proxy.";
    }

    /// <summary>
    /// The leaf, its intermediates and a TLS 1.2 floor. Kestrel presents only what it is handed, and MCP clients never fetch a
    /// missing intermediate (#2562, #5288). The <c>UseHttps</c> call is not shared, so a loopback listener gets no certificate.
    /// </summary>
    /// <param name="https">The options Kestrel hands the <c>UseHttps</c> callback.</param>
    /// <param name="certificate">What <see cref="Resolve"/> returned.</param>
    internal static void ConfigureHttps(HttpsConnectionAdapterOptions https, DarlingWebTls.LoadedCertificate certificate)
    {
        ArgumentNullException.ThrowIfNull(https);

        https.ServerCertificate = certificate.Leaf;

        /* The floor is stated, not inherited: both listeners negotiate TLS 1.2 or 1.3 and nothing older. Left at
           its default the protocol set belongs to the operating system, and that default differs by Windows
           version, so one release would accept a version another refuses (#5288). */
        https.SslProtocols = SslProtocols.Tls12 | SslProtocols.Tls13;

        if (certificate.Chain is { Count: > 0 })
        {
            https.ServerCertificateChain = certificate.Chain;
        }
    }

    /// <summary>What a start line says about loopback when the one listener is HTTPS.</summary>
    internal const string LoopbackOverHttpsPhrase = "the one listener serves HTTPS to loopback too";

    /// <summary>
    /// The start line's loopback sentence. With TLS and a listen <see cref="DarlingHostBinding.ShouldAddLoopbackListeners"/>
    /// declines, one HTTPS listener serves everyone, so "plain HTTP" would be wrong.
    /// </summary>
    /// <param name="plainHttpPhrase">The host's words for "loopback is also bound, plain HTTP".</param>
    /// <param name="tlsServed">Whether the network listener was handed a certificate.</param>
    /// <param name="primaryBind">The address the network listener binds.</param>
    internal static string DescribeLoopbackListener(string plainHttpPhrase, bool tlsServed, IPAddress primaryBind)
    {
        ArgumentNullException.ThrowIfNull(plainHttpPhrase);
        ArgumentNullException.ThrowIfNull(primaryBind);

        return tlsServed && !DarlingHostBinding.ShouldAddLoopbackListeners(primaryBind)
            ? LoopbackOverHttpsPhrase
            : plainHttpPhrase;
    }

    /// <summary>
    /// The name-mismatch warning, or null. Warns when the certificate names neither the listen IP (skipped for a wildcard)
    /// nor the Host guard's admitted name (#4220, #5288). Never refuses. An IP literal host name is ignored, since a dNSName
    /// SAN cannot carry it, and a Unicode name is matched as punycode.
    /// </summary>
    /// <param name="labels">The listener's words.</param>
    /// <param name="certificate">The loaded leaf.</param>
    /// <param name="listenIp">The LAN address the listener binds.</param>
    /// <param name="port">The listener's port.</param>
    /// <param name="hostName">The admitted DNS name, or null.</param>
    internal static string? SanWarning(
        ListenerTlsLabels labels,
        X509Certificate2 certificate,
        IPAddress listenIp,
        int port,
        string? hostName)
    {
        ArgumentNullException.ThrowIfNull(labels);
        ArgumentNullException.ThrowIfNull(certificate);
        ArgumentNullException.ThrowIfNull(listenIp);

        var wildcard = listenIp.Equals(IPAddress.Any) || listenIp.Equals(IPAddress.IPv6Any);
        var dnsName = AsDnsName(hostName);
        if (wildcard && dnsName is null)
        {
            /* Skipped on a wildcard bind, where there is no single address to match against and no name to
               match instead. */
            return null;
        }

        var ipNamed = !wildcard && DarlingManagedPostgres.CertificateSanCoversIp(certificate, listenIp);
        var nameNamed = dnsName is not null && SanCoversDnsName(certificate, ToAsciiForSanMatch(dnsName));
        if (ipNamed || nameNamed)
        {
            return null;
        }

        var portText = port.ToString(CultureInfo.InvariantCulture);
        if (dnsName is null)
        {
            /* The web's text since #2562, and the MCP's when it has no host name. */
            return $"{labels.Surface} TLS certificate carries no iPAddress SAN for {listenIp} — every {labels.Client} "
                + "will report a name mismatch. The anti-DNS-rebind Host allowlist accepts only that "
                + $"literal IP or loopback in the Host header, so a LAN client has to {labels.Reach} to it by IP "
                + $"on port {portText} and a DNS-name-only certificate can never match. Reissue the "
                + "certificate with an iPAddress SAN.";
        }

        const string nameAdvice = "a dNSName SAN for the name (an exact name, or a one-label wildcard such as *.example.com)";
        return wildcard
            ? $"{labels.Surface} TLS certificate carries no dNSName SAN for {dnsName} — every {labels.Client} that "
              + $"connects by that name on port {portText} will report a name mismatch (the listen is a wildcard, so "
              + $"no single IP was checked). Reissue the certificate with {nameAdvice}."
            : $"{labels.Surface} TLS certificate carries neither an iPAddress SAN for {listenIp} nor a dNSName SAN "
              + $"for {dnsName} — every {labels.Client} will report a name mismatch. The anti-DNS-rebind Host "
              + $"allowlist accepts loopback, that literal IP and {dnsName} in the Host header, so a LAN client has to "
              + $"{labels.Reach} to it by one of those on port {portText}. Reissue the certificate with an iPAddress "
              + $"SAN for the IP or {nameAdvice}.";
    }

    /// <summary>
    /// Whether a dNSName SAN names <paramref name="hostName"/> (<see cref="DnsNameMatchesSan"/>). Reads only the SAN
    /// extension, so a subject common name never counts, as in modern clients.
    /// </summary>
    internal static bool SanCoversDnsName(X509Certificate2 certificate, string hostName)
    {
        ArgumentNullException.ThrowIfNull(certificate);
        ArgumentNullException.ThrowIfNull(hostName);

        X509SubjectAlternativeNameExtension? san = null;
        foreach (var extension in certificate.Extensions)
        {
            if (!string.Equals(extension.Oid?.Value, "2.5.29.17", StringComparison.Ordinal))
            {
                continue;
            }

            /* cert.Extensions may hand back a generic X509Extension for the SAN; re-materialize the typed
               view from its raw DER when so, so EnumerateDnsNames is always available. */
            san = extension as X509SubjectAlternativeNameExtension
                ?? new X509SubjectAlternativeNameExtension(extension.RawData);
            break;
        }

        if (san is null)
        {
            return false;
        }

        foreach (var name in san.EnumerateDnsNames())
        {
            if (DnsNameMatchesSan(name, hostName))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Whether a dNSName SAN names <paramref name="hostName"/>, ignoring case and one trailing dot. A wildcard counts only as
    /// the whole left-most label and stands for exactly one label (RFC 6125).
    /// </summary>
    internal static bool DnsNameMatchesSan(string sanName, string hostName)
    {
        ArgumentNullException.ThrowIfNull(sanName);
        ArgumentNullException.ThrowIfNull(hostName);

        var pattern = TrimTrailingDot(sanName.Trim());
        var host = TrimTrailingDot(hostName.Trim());
        if (pattern.Length == 0 || host.Length == 0)
        {
            return false;
        }

        if (!pattern.Contains('*', StringComparison.Ordinal))
        {
            return string.Equals(pattern, host, StringComparison.OrdinalIgnoreCase);
        }

        /* One wildcard, and it is the whole first label: "*." followed by a name with no wildcard of its own. */
        if (!pattern.StartsWith("*.", StringComparison.Ordinal)
            || pattern.IndexOf('*', 1) >= 0
            || pattern.Length == 2)
        {
            return false;
        }

        var firstDot = host.IndexOf('.', StringComparison.Ordinal);
        if (firstDot <= 0 || firstDot == host.Length - 1)
        {
            return false;
        }

        return string.Equals(pattern[2..], host[(firstDot + 1)..], StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>The host name as a DNS name, or null when it is unset, blank, or an IP literal (bracketed IPv6
    /// included, the form <c>Uri.Host</c> returns).</summary>
    private static string? AsDnsName(string? hostName)
    {
        var trimmed = hostName?.Trim();
        if (string.IsNullOrEmpty(trimmed))
        {
            return null;
        }

        var unbracketed = trimmed.Length > 2 && trimmed[0] == '[' && trimmed[^1] == ']' ? trimmed[1..^1] : trimmed;
        return IPAddress.TryParse(unbracketed, out _) ? null : trimmed;
    }

    /// <summary>
    /// The punycode form of <paramref name="dnsName"/>, as SANs carry it (#5288). A name the mapping refuses is returned as
    /// given so the exception never reaches start-up.
    /// </summary>
    private static string ToAsciiForSanMatch(string dnsName)
    {
        if (System.Text.Ascii.IsValid(dnsName))
        {
            return dnsName;
        }

        try
        {
            return new IdnMapping().GetAscii(dnsName);
        }
        catch (ArgumentException)
        {
            return dnsName;
        }
    }

    private static string TrimTrailingDot(string value)
        => value.EndsWith('.') ? value[..^1] : value;
}
