/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Security.Cryptography;
using System.Text;
using System.Text.RegularExpressions;
using System.Threading.Tasks;
using Microsoft.AspNetCore.Http;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// Stamps browser headers on every response, refusals and error pages included, through <c>OnStarting</c>, so a response a
/// gate or failure observer writes later still gets them.
///
/// <para>The policy matches the single-page app (own-origin script, styles and <c>/api/*</c> fetches, no inline script or
/// <c>eval</c>). Where it loosens:</para>
/// <list type="bullet">
/// <item>Pre-sign-in pages with inline blocks get <see cref="PolicyForInlinePage"/>, which adds exactly their hashes.</item>
/// <item><c>style-src-attr 'unsafe-inline'</c>: built elements set <c>style</c> attributes, which cannot run script.</item>
/// <item><c>img-src data:</c>: the bell icon in <c>css/app.css</c> and chart image export.</item>
/// <item><c>frame-ancestors 'none'</c>, with <c>X-Frame-Options: DENY</c> for browsers that read only that.</item>
/// </list>
///
/// <para><c>blob:</c> downloads are navigations these directives do not govern, so it is not listed.</para>
/// </summary>
internal sealed class DarlingWebSecurityHeaders
{
    internal const string ContentSecurityPolicyHeader = "Content-Security-Policy";

    /// <summary>One year of HSTS, no subdomains, sent only when <c>web.network.hsts</c> is true (off by default, because
    /// a browser keeps it for a year and it cannot be recalled). HSTS is per host name and ignores the port (RFC 6797):
    /// once a browser has reached the dashboard over HTTPS by name, it uses HTTPS for every port of that name, including
    /// another service speaking plain HTTP. Sent only on a response to an HTTPS request (the connection's scheme, or a
    /// configured proxy's forwarded scheme). A browser ignores it over plain HTTP, and the loopback listeners are plain.</summary>
    internal const string StrictTransportSecurityValue = "max-age=31536000";

    internal const string ContentSecurityPolicy =
        "default-src 'self'; script-src 'self'; style-src 'self'; style-src-attr 'unsafe-inline'; "
        + "img-src 'self' data:; connect-src 'self'; object-src 'none'; base-uri 'none'; form-action 'self'; "
        + "frame-ancestors 'none'";

    private static readonly Regex s_scriptBlock = new(
        @"<script\b[^>]*>(?<body>.*?)</script>", RegexOptions.Singleline | RegexOptions.IgnoreCase | RegexOptions.CultureInvariant);

    private static readonly Regex s_styleBlock = new(
        @"<style\b[^>]*>(?<body>.*?)</style>", RegexOptions.Singleline | RegexOptions.IgnoreCase | RegexOptions.CultureInvariant);

    private readonly RequestDelegate _next;

    private readonly bool _sendHsts;

    private readonly Uri? _publicOrigin;

    /// <param name="publicOrigin">#8323: <c>web.publicBaseUrl</c>'s scheme and host (<see cref="ParsePublicOrigin"/>), or null
    /// when it is unset; the opener policy's trust decision reads it beside the request's own origin.</param>
    public DarlingWebSecurityHeaders(RequestDelegate next, bool sendHsts = false, Uri? publicOrigin = null)
    {
        _next = next;
        _sendHsts = sendHsts;
        _publicOrigin = publicOrigin;
    }

    public Task InvokeAsync(HttpContext context)
    {
        context.Response.OnStarting(state =>
        {
            var headers = ((HttpContext)state).Response.Headers;

            /* A page that needs inline blocks sets its own policy before it writes (PolicyForInlinePage);
               every other response gets the default. */
            if (!headers.ContainsKey(ContentSecurityPolicyHeader))
            {
                headers[ContentSecurityPolicyHeader] = ContentSecurityPolicy;
            }

            headers.XFrameOptions = "DENY";
            headers.XContentTypeOptions = "nosniff";
            headers["Referrer-Policy"] = "no-referrer";

            /* An HTML page (the app shell, the sign-in page, the signed-in landing page and the re-navigation page)
               opens in its own browsing context group, so a page on another site that opened it keeps no window
               reference to it (#6286). Nothing here opens a popup or reads window.opener: sign-in is a full-page
               redirect. #8096: sent only where a browser honours it (IsTrustworthyOrigin): over plain http on a LAN
               address the browser ignores the header and logs an error on every navigation, in front of any real one.
               #8323: the configured public origin is judged with the request, for the browser behind a reverse proxy
               that rewrites Host to this service's own loopback address. */
            if (headers.ContentType.ToString().StartsWith("text/html", StringComparison.OrdinalIgnoreCase)
                && IsTrustworthyOrigin(((HttpContext)state).Request, _publicOrigin))
            {
                headers["Cross-Origin-Opener-Policy"] = "same-origin";
            }
            if (_sendHsts && ((HttpContext)state).Request.IsHttps)
            {
                headers.StrictTransportSecurity = StrictTransportSecurityValue;
            }

            return Task.CompletedTask;
        }, context);

        return _next(context);
    }

    /// <summary>
    /// Whether a browser treats the request's origin as trustworthy (Secure Contexts), the only place it honours
    /// <c>Cross-Origin-Opener-Policy</c>: https (the connection's scheme, or a configured proxy's forwarded scheme), or a
    /// loopback host (<c>localhost</c>, <c>127.0.0.1</c>, <c>::1</c>) over plain http. The loopback listeners are plain
    /// http, so the policy still reaches the default dashboard address.
    /// </summary>
    internal static bool IsTrustworthyOrigin(HttpRequest request)
    {
        if (request.IsHttps)
        {
            return true;
        }

        var host = request.Host.Host;
        return !string.IsNullOrEmpty(host) && HostHeaderGuard.IsAllowedHost(host, networkListenIp: null);
    }

    /// <summary>
    /// <see cref="IsTrustworthyOrigin(HttpRequest)"/> plus the configured <c>web.publicBaseUrl</c>, when set: the header is sent
    /// only when both are trustworthy (#8323).
    ///
    /// <para>A proxy that rewrites <c>Host</c> to its upstream (nginx <c>proxy_pass</c> by default) makes every LAN browser look
    /// like loopback, while the proxy's plain-http name decides what the browser honours. A plain-http LAN request is
    /// untrustworthy whatever the public origin says.</para>
    ///
    /// <para>A trusted proxy's forwarded scheme and host have already replaced the request's own. Other forwarded headers are
    /// never read.</para>
    /// </summary>
    internal static bool IsTrustworthyOrigin(HttpRequest request, Uri? publicOrigin) =>
        IsTrustworthyOrigin(request) && (publicOrigin is null || IsTrustworthyPublicOrigin(publicOrigin));

    /// <summary>Whether a browser treats <paramref name="publicOrigin"/> as a trustworthy origin: https, or a loopback host
    /// (<c>localhost</c>, <c>127.0.0.1</c>, <c>::1</c>) over plain http.</summary>
    internal static bool IsTrustworthyPublicOrigin(Uri publicOrigin)
    {
        ArgumentNullException.ThrowIfNull(publicOrigin);
        if (string.Equals(publicOrigin.Scheme, Uri.UriSchemeHttps, StringComparison.OrdinalIgnoreCase))
        {
            return true;
        }

        var host = publicOrigin.IdnHost;
        return !string.IsNullOrEmpty(host) && HostHeaderGuard.IsAllowedHost(host, networkListenIp: null);
    }

    /// <summary>#8323: <c>web.publicBaseUrl</c> as an absolute http or https URI, or null when it is unset or does not parse
    /// as one: the same acceptance rule the triage links and the Host allowlist apply to the setting.</summary>
    internal static Uri? ParsePublicOrigin(string? publicBaseUrl)
    {
        var trimmed = publicBaseUrl?.Trim();
        if (string.IsNullOrEmpty(trimmed)
            || !Uri.TryCreate(trimmed, UriKind.Absolute, out var uri)
            || (!string.Equals(uri.Scheme, Uri.UriSchemeHttp, StringComparison.OrdinalIgnoreCase)
                && !string.Equals(uri.Scheme, Uri.UriSchemeHttps, StringComparison.OrdinalIgnoreCase)))
        {
            return null;
        }

        return uri;
    }

    /// <summary>
    /// The default policy plus the SHA-256 of every inline <c>&lt;script&gt;</c> and <c>&lt;style&gt;</c> block in
    /// <paramref name="html"/>, so only those inline blocks run. The hash is over the LF form, since the browser's parser
    /// normalizes line endings first. Call once per page on constant text and keep the result.
    /// </summary>
    internal static string PolicyForInlinePage(string html)
    {
        ArgumentNullException.ThrowIfNull(html);
        var scriptHashes = HashBlocks(s_scriptBlock, html);
        var styleHashes = HashBlocks(s_styleBlock, html);
        var policy = ContentSecurityPolicy;
        if (scriptHashes.Length > 0)
        {
            policy = policy.Replace("script-src 'self'", "script-src 'self' " + scriptHashes, StringComparison.Ordinal);
        }

        if (styleHashes.Length > 0)
        {
            policy = policy.Replace("style-src 'self';", "style-src 'self' " + styleHashes + ";", StringComparison.Ordinal);
        }

        return policy;
    }

    /// <summary>The text with every CRLF and lone CR turned into LF: the form a browser's HTML parser hands to the
    /// policy check (HTML Standard, "preprocessing the input stream").</summary>
    internal static string NormalizeLineEndings(string text)
    {
        ArgumentNullException.ThrowIfNull(text);
        return text.Replace("\r\n", "\n", StringComparison.Ordinal).Replace('\r', '\n');
    }

    private static string HashBlocks(Regex pattern, string html)
    {
        var hashes = new List<string>();
        foreach (Match match in pattern.Matches(html))
        {
            /* A browser's HTML parser turns every CR LF and lone CR into LF before it builds the block's text, and the
               hash is taken over that text. A page held in a source file with CR LF line ends (this repository's
               default) would otherwise get a hash of text the browser never sees, and the block would stay blocked. */
            var body = match.Groups["body"].Value.Replace("\r\n", "\n", StringComparison.Ordinal).Replace('\r', '\n');
            if (body.Length == 0)
            {
                continue;
            }

            var token = "'sha256-" + Convert.ToBase64String(SHA256.HashData(Encoding.UTF8.GetBytes(body))) + "'";
            if (!hashes.Contains(token))
            {
                hashes.Add(token);
            }
        }

        return string.Join(' ', hashes);
    }
}
