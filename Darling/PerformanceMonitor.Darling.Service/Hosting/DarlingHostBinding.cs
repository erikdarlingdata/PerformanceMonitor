/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Runtime.Versioning;
using System.Security.Cryptography;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Service.Hosting;

/// <summary>
/// The surface-agnostic bind and auth helpers shared by the MCP host (<see cref="Mcp.DarlingMcpHostService"/>) and the web host
/// (<see cref="Mcp.DarlingWebHostService"/>): the LAN-exposure ladder, the in-app CIDR check, the loopback collision guard and the
/// constant-time token compare, kept in one place so the two hosts cannot drift.
///
/// <para>Everything here is pure (no logger, no server). The (mode, reason) split lets the caller map a reason to a log
/// severity while the ladder stays free of side effects.</para>
/// </summary>
internal static class DarlingHostBinding
{
    /// <summary>
    /// #9837: the content root of every host the service builds: the folder that holds the binaries. A default host builder takes
    /// the working folder and watches every folder under it for a changed <c>appsettings.json</c>, one inotify watch per folder on
    /// Linux. A systemd unit with no <c>WorkingDirectory</c> runs in <c>/</c>, so that walks the whole file system before READY=1
    /// and can outlast the unit's start timeout. The Windows service lifetime sets the same folder because its working folder is
    /// System32.
    /// </summary>
    internal static string ContentRoot => AppContext.BaseDirectory;

    /// <summary>The effective bind. <see cref="LoopbackOnly"/> is the secure default;
    /// <see cref="NetworkAndLoopback"/> binds the LAN interface behind the surface's auth gate.</summary>
    internal enum BindMode
    {
        LoopbackOnly,
        NetworkAndLoopback,
    }

    /// <summary>WHY the bind resolved as it did — the caller maps this to a severity (Round-4 #7).
    /// Member order is pinned equal to the MCP host's nested <c>McpBindReason</c> (a test enforces it) so the
    /// MCP forwarders can cast between them.</summary>
    internal enum BindReason
    {
        /// <summary>No network block, or a loopback/absent listen — the byte-for-byte-today loopback server.</summary>
        LoopbackByDefault,

        /// <summary>All preconditions met: non-loopback listen + managed + token present + valid allowFrom CIDR.</summary>
        NetworkExposed,

        /// <summary>#9894: a non-loopback listen with postgres.managed = false outside a container, and no login of the surface's own:
        /// postgres.webConnectionString / postgres.mcpConnectionString is unset, or names the store owner's login. Network exposure
        /// there needs the dedicated login, so the surface stays on loopback (Critical). In a container (#1804) the compose port
        /// mapping is the boundary and exposure is honored, with the same line logged.</summary>
        DedicatedLoginRequired,

        /// <summary>Exposed + managed but the listen value is not a parseable IP — fail-closed to loopback.</summary>
        ListenInvalid,

        /// <summary>Exposed + managed but no bearer token — fail-closed to loopback.</summary>
        TokenMissing,

        /// <summary>Exposed + managed + token but allowFrom is missing, is not a valid CIDR list (one CIDR, or CIDRs separated by commas, #5288), or an entry's family does not match the listen — fail-closed to loopback.</summary>
        AllowFromInvalid,

        /// <summary>#9894: the surface's own login passed the name check, but the probe found it holds something the probe refuses (a superuser, a member of the store owner role, and so on:
        /// see <see cref="DarlingStoreLogins.LoginProbeVerdict.Unprivileged"/>) - fail-closed to loopback (Critical). Only <see cref="ApplyLoginProbe"/> sets it.</summary>
        LoginPrivileged,

        /// <summary>#9894: the probe of the surface's own login could not run (no connection, or its query failed) - fail-closed to loopback
        /// (Critical). Only <see cref="ApplyLoginProbe"/> sets it.</summary>
        LoginProbeFailed,

        /// <summary>#9894: the surface's own connection string names a user, but postgres.connectionString (the owner's) names none, so the
        /// names cannot prove the two logins differ - fail-closed to loopback (Critical), the same answer the name check gives everywhere. Set by
        /// <see cref="RefuseUnknownOwner"/> in place of <see cref="DedicatedLoginRequired"/>, so the line can say what to fix.</summary>
        OwnerUserUnknown,
    }

    /// <summary>The (mode, reason) pair returned by <see cref="ResolveBind"/>.</summary>
    internal readonly record struct BindDecision(BindMode Mode, BindReason Reason);

    /// <summary>
    /// Whether this process runs inside a container (#1804): the official .NET images set <c>DOTNET_RUNNING_IN_CONTAINER=true</c>.
    /// It reads the environment, so it lives beside <see cref="ResolveBind"/> and callers pass it in, keeping the ladder testable.
    /// </summary>
    internal static bool IsRunningInContainer
        => string.Equals(
            Environment.GetEnvironmentVariable("DOTNET_RUNNING_IN_CONTAINER"),
            "true",
            StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// Pure resolution of an effective host bind. Returns <see cref="BindMode.NetworkAndLoopback"/> only when all hold:
    /// <paramref name="listen"/> is a genuine non-loopback IP (<see cref="DarlingNetwork.IsExposedListenAddress"/>), the store
    /// allows it (<paramref name="managed"/>, a container, or <paramref name="dedicatedLogin"/>, #9894: an own store outside a
    /// container whose surface has a connection string naming a login other than the owner's), a bearer token is present
    /// (<paramref name="tokenPresent"/>, presence only), and <paramref name="allowFrom"/> is a valid CIDR list (#5288, see
    /// <see cref="CidrAllowList"/>) whose every entry is in the listen address's family. Otherwise loopback-only with the
    /// reason. Never throws.
    /// </summary>
    internal static BindDecision ResolveBind(
        string? listen, string? allowFrom, bool tokenPresent, bool managed,
        bool inContainer = false, bool dedicatedLogin = false)
    {
        var exposed = DarlingNetwork.IsExposedListenAddress(listen);

        /* Not exposed = the secure default. */
        if (!exposed)
        {
            return new BindDecision(BindMode.LoopbackOnly, BindReason.LoopbackByDefault);
        }

        /* Exposed. The bundled store and a container (#1804: the compose port mapping is the boundary, and a loopback bind
           would be dead through it) expose under the token and CIDR preconditions below. A store the service does not
           manage, outside a container (#9894), exposes the same way only when the surface has a login of its own, one
           other than the owner's: the owner login holds more than a network-facing surface should hold. Without it the
           surface stays on loopback, and this dominates a missing/invalid listen/token/allowFrom so the operator sees
           the actionable "set the dedicated login" line first. */
        if (!managed && !inContainer && !dedicatedLogin)
        {
            return new BindDecision(BindMode.LoopbackOnly, BindReason.DedicatedLoginRequired);
        }

        /* The listen must be a parseable IP. IsExposedListenAddress treats a non-IP value (localhost, a
           hostname, "*") as "exposed" so it is never silently bound; here it degrades to loopback rather than
           throwing when the host later does IPAddress.Parse. exposed => listen is non-empty. */
        if (!IPAddress.TryParse(listen!.Trim(), out var listenIp))
        {
            return new BindDecision(BindMode.LoopbackOnly, BindReason.ListenInvalid);
        }

        /* Token presence only (no decryption here — that is an effectful, Windows-only step the host does). */
        if (!tokenPresent)
        {
            return new BindDecision(BindMode.LoopbackOnly, BindReason.TokenMissing);
        }

        /* allowFrom must be a valid CIDR LIST (#5288: one CIDR, or CIDRs separated by commas; CidrAllowList
           holds the exact rules — host bits are MASKED rather than refused, an empty entry or an IPv4-mapped
           IPv6 entry is refused) and EVERY entry's address family must match the listen: a mismatched entry
           can never admit a client on a listener bound to the other family, which is dead config, and the old
           single-CIDR form of this rule existed to refuse dead config loudly rather than 403 every network
           client in silence. One wrong entry degrades the whole listener (Critical, loopback-only) instead of
           being dropped, because a quietly narrower list is the wrong way to learn about a typo.

           The rule stays strict on a "::" listen. Kestrel binds IPv6Any dual-stack, so IPv4 clients DO arrive
           there, as IPv4-mapped IPv6 addresses (IsRemoteAddressAllowed unwraps them before it asks the list),
           yet an IPv4 entry is still refused: "::" takes IPv6 entries only. */
        if (!CidrAllowList.TryParse(allowFrom, out var allowList)
            || !allowList.AllInFamily(listenIp.AddressFamily))
        {
            return new BindDecision(BindMode.LoopbackOnly, BindReason.AllowFromInvalid);
        }

        return new BindDecision(BindMode.NetworkAndLoopback, BindReason.NetworkExposed);
    }

    /// <summary>
    /// Pure severity map for a <see cref="ResolveBind"/> reason: the fail-closed degrades are <see cref="LogLevel.Critical"/>
    /// and <see cref="BindReason.NetworkExposed"/> and <see cref="BindReason.LoopbackByDefault"/> are silent (null).
    /// </summary>
    internal static LogLevel? MapBindReasonSeverity(BindReason reason) => reason switch
    {
        BindReason.ListenInvalid => LogLevel.Critical,
        BindReason.TokenMissing => LogLevel.Critical,
        BindReason.AllowFromInvalid => LogLevel.Critical,
        BindReason.DedicatedLoginRequired => LogLevel.Critical,
        BindReason.LoginPrivileged => LogLevel.Critical,
        BindReason.LoginProbeFailed => LogLevel.Critical,
        BindReason.OwnerUserUnknown => LogLevel.Critical,
        _ => null,
    };

    /// <summary>
    /// Pure (#9894): applies the probe of a surface's own login to a bind that would expose it. Only an explicit
    /// <see cref="DarlingStoreLogins.LoginProbeVerdict.Unprivileged"/> passes. A privileged login, a probe that could not run and
    /// any unnamed value turn the exposure into loopback-only, so an unfilled probe result (the zero value is Failed) refuses
    /// too. A privileged login gets the reason that says so, every other refusal the probe-failed reason.
    /// </summary>
    internal static BindDecision ApplyLoginProbe(BindDecision bind, DarlingStoreLogins.LoginProbeResult probe)
    {
        if (bind.Mode != BindMode.NetworkAndLoopback || probe.Verdict == DarlingStoreLogins.LoginProbeVerdict.Unprivileged)
        {
            return bind;
        }

        return new BindDecision(
            BindMode.LoopbackOnly,
            probe.Verdict == DarlingStoreLogins.LoginProbeVerdict.Privileged ? BindReason.LoginPrivileged : BindReason.LoginProbeFailed);
    }

    /// <summary>
    /// Pure (#9894): when the resolver refused for want of a dedicated login (<see cref="BindReason.DedicatedLoginRequired"/>) and
    /// postgres.connectionString names no user (<see cref="DarlingStoreLogins.LoginNameCheck.OwnerUserUnknown"/>), the reason
    /// becomes <see cref="BindReason.OwnerUserUnknown"/>, still loopback-only, so the line can say to name the owner's user.
    /// Any other decision is returned as is.
    /// </summary>
    internal static BindDecision RefuseUnknownOwner(BindDecision bind, DarlingStoreLogins.LoginNameCheck names) =>
        bind.Reason == BindReason.DedicatedLoginRequired && names == DarlingStoreLogins.LoginNameCheck.OwnerUserUnknown
            ? new BindDecision(BindMode.LoopbackOnly, BindReason.OwnerUserUnknown)
            : bind;

    /// <summary>
    /// #9894: the bind a host start takes for one surface, with the probe of its login. Outside a container on a store the service
    /// does not manage, a surface that would listen on the network connects once with its own login and is exposed only if that
    /// login holds nothing the probe refuses. The names decide first: no login of its own
    /// (<see cref="BindReason.DedicatedLoginRequired"/>) or an owner string that names no user (<see cref="BindReason.OwnerUserUnknown"/>,
    /// through <see cref="RefuseUnknownOwner"/>) is refused without a connection, because the names cannot then prove the two
    /// logins differ. A managed store and a container never probe (the managed roles are the service's own and the compose port
    /// mapping is the boundary), and neither does a front door (<paramref name="frontDoor"/>, #9985: it holds no store).
    /// <paramref name="resolve"/> is the surface's resolver with its login flag. <paramref name="probe"/> is injectable and defaults
    /// to <see cref="DarlingStoreLogins.ProbeSurfaceLoginAsync"/>. Returns the probe's result too, for the line that names its error class.
    /// </summary>
    internal static async Task<(BindDecision Bind, DarlingStoreLogins.LoginProbeResult? Probe)> ResolveBindWithLoginProbeAsync(
        DarlingStoreLogins.Surface surface, PostgresConfig postgres, bool inContainer, Func<bool, BindDecision> resolve,
        CancellationToken cancellationToken,
        Func<DarlingStoreLogins.Surface, PostgresConfig, CancellationToken, Task<DarlingStoreLogins.LoginProbeResult>>? probe = null,
        bool frontDoor = false)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        ArgumentNullException.ThrowIfNull(resolve);

        /* #9985: a front door holds no store, so the store-login precondition (a dedicated login, and the probe of it) does not apply: there
           is no owner login for the surface to hold. The rule counts as met, and every other rule of the ladder (token, allowFrom, listen)
           still decides. Without this a front door outside a container could never listen on the network: its absent postgres section reads
           as "no dedicated login", and the probe has no store to connect to. */
        if (frontDoor)
        {
            return (resolve(true), null);
        }

        if (postgres.Managed || inContainer)
        {
            return (resolve(false), null);
        }

        var names = DarlingStoreLogins.CheckLoginNames(surface, postgres);
        var candidate = RefuseUnknownOwner(resolve(names == DarlingStoreLogins.LoginNameCheck.Dedicated), names);
        if (candidate.Mode != BindMode.NetworkAndLoopback)
        {
            return (candidate, null);
        }

        var result = probe is null
            ? await DarlingStoreLogins.ProbeSurfaceLoginAsync(surface, postgres, cancellationToken)
            : await probe(surface, postgres, cancellationToken);
        return (ApplyLoginProbe(candidate, result), result);
    }

    /// <summary>
    /// Whether to also bind the two loopback families beside the network listener. Skipped when the listen value is a loopback
    /// address or a wildcard (<c>0.0.0.0</c> and <c>::</c> already cover loopback), because an explicit loopback bind on the same
    /// port would collide (WSAEADDRINUSE).
    /// </summary>
    internal static bool ShouldAddLoopbackListeners(IPAddress listenIp)
        => !(IPAddress.IsLoopback(listenIp)
             || listenIp.Equals(IPAddress.Any)
             || listenIp.Equals(IPAddress.IPv6Any));

    /// <summary>
    /// Pure in-app CIDR check: is <paramref name="remoteIp"/> allowed? Loopback (<c>127.0.0.0/8</c> or <c>::1</c>, including the
    /// IPv4-mapped form) is always allowed, because it is not in <paramref name="allowedCidr"/>. Everything else must fall inside
    /// any entry (#5288). An IPv4-mapped IPv6 remote (how an IPv4 client reaches a dual-stack <c>::</c> listener) is unwrapped to
    /// IPv4 first. A null remote and an empty (<c>default</c>) list fail closed.
    /// </summary>
    internal static bool IsRemoteAddressAllowed(IPAddress? remoteIp, CidrAllowList allowedCidr)
    {
        if (remoteIp is null)
        {
            return false;
        }

        var ip = remoteIp.IsIPv4MappedToIPv6 ? remoteIp.MapToIPv4() : remoteIp;
        return IPAddress.IsLoopback(ip) || allowedCidr.Contains(ip);
    }

    /// <summary>
    /// Pure Host-header allowlist, the DNS-rebinding guard both Darling hosts install as their first middleware in both bind
    /// modes. The decision lives in <see cref="PerformanceMonitor.Common.HostHeaderGuard"/> so Lite's MCP host runs the same code
    /// (#1648). Pass <paramref name="networkListenIp"/> = null in loopback-only mode.
    ///
    /// <para><paramref name="extraAllowedHost"/> admits one more exact Host value: the web host passes <c>web.publicBaseUrl</c>'s
    /// host (#4220) and the MCP host passes <c>mcp.network.hostName</c> (#5288, network mode only). It is operator-configured, and a
    /// DNS rebind needs a hostname the attacker chooses. It is compared case-insensitively, with no port, as given. ASP.NET Core
    /// has already decoded <c>HttpRequest.Host.Host</c> (punycode arrives as <c>b&#252;cher.example</c>), so each host converts its
    /// configured name once with <c>HostString.FromUriComponent(...).Host</c> before passing it (#5288).</para>
    /// </summary>
    internal static bool IsAllowedHost(string? host, IPAddress? networkListenIp, string? extraAllowedHost = null)
        => HostHeaderGuard.IsAllowedHost(host, networkListenIp)
        || (!string.IsNullOrEmpty(host) && !string.IsNullOrEmpty(extraAllowedHost)
            && string.Equals(host, extraAllowedHost, StringComparison.OrdinalIgnoreCase));

    /// <summary>The fewest characters an access token may have (<see cref="McpTokenFloor.MinimumLength"/>, the floor both
    /// apps share). The <c>--configure-network</c> wizard generates 32; a shorter one was typed by hand (a <c>file:</c>/<c>env:</c>
    /// reference, or a plaintext <c>token</c>), and below this it is too short to protect a network-facing port.</summary>
    internal const int MinimumTokenLength = McpTokenFloor.MinimumLength;

    /// <summary>The fewest different characters an access token may use (<see cref="McpTokenFloor.MinimumDistinctCharacters"/>).
    /// Length alone passes a token such as sixteen copies of one letter, which a handful of guesses finds; this keeps the floor
    /// from being met by padding. A generated token (the wizard's 32 random characters, or the README's one-liner) is far above it.</summary>
    internal const int MinimumDistinctTokenCharacters = McpTokenFloor.MinimumDistinctCharacters;

    /// <summary>
    /// Pure: why a resolved token cannot gate an exposed surface, or null when it can. The decision is
    /// <see cref="McpTokenFloor.Clears"/>, the rule Lite's <c>McpTokenStore.IsUsableToken</c> also uses. An empty, too short
    /// (<see cref="MinimumTokenLength"/>) or too repetitive (<see cref="MinimumDistinctTokenCharacters"/>) token fails closed. The
    /// text never gives the token's value or length.
    /// </summary>
    internal static string? DescribeTokenProblem(string? token)
    {
        if (McpTokenFloor.Clears(token))
        {
            return null;
        }

        if (string.IsNullOrWhiteSpace(token))
        {
            return "resolved to empty after decryption";
        }

        if (token.Length < MinimumTokenLength)
        {
            return $"is shorter than {MinimumTokenLength} characters, and at least {MinimumTokenLength} are required for an exposed surface "
                + "(--configure-network generates 32; to make one yourself, see the token note in the README)";
        }

        return $"uses fewer than {MinimumDistinctTokenCharacters} different characters, and at least {MinimumDistinctTokenCharacters} are required for an exposed surface "
            + "(--configure-network generates a random 32-character token; to make one yourself, see the token note in the README)";
    }

    /// <summary>What the floor decided for one resolved token: whether the network bind stays on, and the
    /// <see cref="DescribeTokenProblem"/> text when it does not (null when the token clears the floor).</summary>
    internal readonly record struct TokenFloorOutcome(bool NetworkMode, string? Problem);

    /// <summary>
    /// Pure: applies the floor to the token a start resolved. A token under it turns the network bind off (the host logs
    /// <see cref="TokenFloorOutcome.Problem"/> at Critical and binds loopback-only). A token that clears it leaves
    /// <paramref name="networkMode"/> as it was.
    /// </summary>
    internal static TokenFloorOutcome ApplyTokenFloor(string token, bool networkMode)
    {
        var problem = DescribeTokenProblem(token);
        return new TokenFloorOutcome(problem is null && networkMode, problem);
    }

    /// <summary>
    /// Pure: parses <c>network.trustedProxies</c>, each entry an IP or a CIDR, into the networks whose forwarded headers the host
    /// honors. A bare IP becomes its single-address network. Null or empty means none. Returns false with
    /// <paramref name="problem"/> set when an entry does not parse or is not written the plain way
    /// (<see cref="CidrAllowList.IsPlainCidrText"/>, as for <c>allowFrom</c>), and the caller fails closed.
    /// </summary>
    internal static bool TryParseTrustedProxies(
        IReadOnlyList<string>? entries, out IReadOnlyList<IPNetwork> proxies, out string? problem)
    {
        problem = null;
        var parsed = new List<IPNetwork>();
        if (entries is not null)
        {
            foreach (var raw in entries)
            {
                var entry = raw?.Trim();
                if (string.IsNullOrEmpty(entry))
                {
                    continue;
                }

                /* The same plain-text rule allowFrom uses (CidrAllowList.IsPlainCidrText): the parsers read an octal,
                   hex or short-form address as a different network than the one written. A bare IP is checked as
                   the address of a CIDR. */
                if (IPNetwork.TryParse(entry, out var network))
                {
                    if (CidrAllowList.IsPlainCidrText(entry))
                    {
                        parsed.Add(network);
                        continue;
                    }
                }
                else if (IPAddress.TryParse(entry, out var address))
                {
                    if (CidrAllowList.IsPlainCidrText(entry + "/0"))
                    {
                        parsed.Add(new IPNetwork(address, address.AddressFamily == AddressFamily.InterNetworkV6 ? 128 : 32));
                        continue;
                    }
                }
                else
                {
                    proxies = Array.Empty<IPNetwork>();
                    problem = $"'{entry}' is neither an IP address nor a CIDR";
                    return false;
                }

                proxies = Array.Empty<IPNetwork>();
                problem = $"'{entry}' is not written as a plain address/prefix (four decimal numbers 0-255 with no leading zero, or an IPv6 address)";
                return false;
            }
        }

        proxies = parsed;
        return true;
    }

    /// <summary>
    /// Pure constant-time token comparison. Both tokens are hashed to 32 bytes first, so it leaks neither token nor length. An empty
    /// <paramref name="expected"/> never authorizes. Used by the MCP host's Bearer check and the web host's sign-in form check.
    /// </summary>
    internal static bool FixedTimeTokenEquals(string? presented, string? expected)
    {
        if (string.IsNullOrEmpty(expected) || string.IsNullOrEmpty(presented))
        {
            return false;
        }

        var expectedHash = SHA256.HashData(Encoding.UTF8.GetBytes(expected));
        var presentedHash = SHA256.HashData(Encoding.UTF8.GetBytes(presented));
        return CryptographicOperations.FixedTimeEquals(expectedHash, presentedHash);
    }

    /* ---------------------------------------------------------------------------------------------------
       WHICH PLANE decided this endpoint is on, and on what port (#2389). One <c>mcp</c> object in darling.json
       has TWO owners: <c>enabled</c>/<c>port</c> are a first-run SEED that the store's config_service row
       overrides forever after, while <c>network.*</c> (listen / allowFrom / the DPAPI token) is file-only and
       restart-only. Nothing in the file distinguishes them, so an operator who edits mcp.enabled, restarts and
       greps the log finds "Starting MCP server on http://<lan-ip>:5152" -- true, and then contradicted five
       seconds later when the worker's first publish arrives and the supervisor reconciles to the store.

       network.* deliberately STAYS file-only rather than being moved into the store to match: the DPAPI token
       is LocalMachine-scoped, so a blob in config_service is undecryptable on any other host that reads that
       store, and a bind address + CIDR + token living in config_service would let a REMOTE admin store
       connection -- the pivot the postgres.network role warning already names -- re-point this listener onto a
       LAN interface behind a credential of its own choosing. Exposure should require touching the host. So the
       split is kept and made VISIBLE instead: the effective values carry their origin into the start line, and
       a disagreement is reported at the point of override rather than left to be inferred from two INFO lines.
       --------------------------------------------------------------------------------------------------- */

    /// <summary>Which plane supplied the effective enable/port a host supervisor is acting on (#2389).</summary>
    internal enum EndpointToggleOrigin
    {
        /// <summary>darling.json, because the worker has not published yet (still bootstrapping, or it never
        /// reached the store). PROVISIONAL: the control plane can contradict it within one poll interval.</summary>
        File,

        /// <summary>The store's <c>config.config_service</c> row, published by the worker. Authoritative.</summary>
        ControlPlane,
    }

    /// <summary>The effective (enabled, port) a supervisor acts on, WITH its provenance (#2389).
    /// <see cref="EnabledOverridden"/> / <see cref="PortOverridden"/> are true only when the control plane
    /// supplied a value that DIFFERS from darling.json's -- the reportable disagreement.</summary>
    internal readonly record struct EndpointToggle(
        bool Enabled, int Port, EndpointToggleOrigin Origin, bool EnabledOverridden, bool PortOverridden);

    /// <summary>
    /// Pure: the store row wins whenever the worker has published one. It also reports where the values came from and whether they
    /// contradict the file.
    /// </summary>
    internal static EndpointToggle ResolveEndpointToggle((bool Enabled, int Port)? published, bool fileEnabled, int filePort)
        => published is null
            ? new EndpointToggle(fileEnabled, filePort, EndpointToggleOrigin.File, false, false)
            : new EndpointToggle(
                published.Value.Enabled,
                published.Value.Port,
                EndpointToggleOrigin.ControlPlane,
                EnabledOverridden: published.Value.Enabled != fileEnabled,
                PortOverridden: published.Value.Port != filePort);

    /// <summary>
    /// Pure: the provenance clause of the start line, which says whether the control plane or darling.json (provisional, the control
    /// plane has not published yet) is the authority.
    /// </summary>
    internal static string DescribeToggleOrigin(EndpointToggle toggle)
        => toggle.Origin == EndpointToggleOrigin.ControlPlane
            ? "the control plane (config.config_service)"
            : "darling.json (PROVISIONAL - the control plane has not published yet and may stop or rebind this server)";

    /// <summary>
    /// Pure: the one-line report of a control-plane override, or null when the two planes agree or nothing is published.
    /// <paramref name="section"/> is the darling.json object name, the config_service column prefix and the CLI verb suffix at once
    /// ("mcp" gives mcp.enabled, config_service.mcp_enabled and --enable-mcp), so the MCP and web wordings cannot drift. The file
    /// values are passed in so the message quotes what the caller loaded.
    /// </summary>
    internal static string? DescribeToggleOverride(
        EndpointToggle toggle, string section, string surface, bool fileEnabled, int filePort)
    {
        if (toggle.Origin != EndpointToggleOrigin.ControlPlane || (!toggle.EnabledOverridden && !toggle.PortOverridden))
        {
            return null;
        }

        var fields = new List<string>(2);
        if (toggle.EnabledOverridden)
        {
            fields.Add(
                $"enabled is {(fileEnabled ? "true" : "false")} in darling.json ({section}.enabled) but "
                + $"{(toggle.Enabled ? "true" : "false")} in config.config_service.{section}_enabled");
        }

        if (toggle.PortOverridden)
        {
            fields.Add($"port is {filePort} in darling.json ({section}.port) but {toggle.Port} in config.config_service.{section}_port");
        }

        /* The ownership disclosure is unconditional because it is true in every state; the CONSEQUENCE is not.
           Review catch: a single closing sentence claiming "the control plane keeps this endpoint off" is wrong
           whenever the control plane turned it ON despite the file, and wrong for a port-only mismatch where
           both planes agree it runs -- which is the likelier real case. So the state-specific half is emitted
           only in the state it describes. */
        var consequence = toggle.Enabled
            ? " It is what this RUNNING endpoint is bound and gated by, and no store setting can move it."
            : " It is not what is keeping this endpoint down, and it takes effect as written the moment the "
                + "control plane enables it.";

        return $"{surface} configuration disagrees across the two planes and the CONTROL PLANE WINS: "
            + string.Join("; ", fields)
            + $". After the first run darling.json's {section}.enabled/{section}.port are only the SEED -- change them with "
            + $"--enable-{section}/--disable-{section} or the Viewer's Settings, or the file values will keep being ignored. "
            + $"The {section}.network block is the OPPOSITE: file-only, restart-only, no store equivalent -- the control "
            + "plane cannot change where this endpoint binds or what token it requires."
            + consequence;
    }

    /* ---------------------------------------------------------------------------------------------------
       #2414: the same split, one layer down -- which port a FIREWALL rule is named for.

       A scoped rule carries its port inside its DisplayName ("PerformanceMonitor Darling MCP (port 5152)"),
       so the port is not a parameter of the rule, it IS the rule's identity. The endpoint binds the CONTROL
       PLANE's port; every firewall surface used to derive both the name and the -LocalPort from darling.json.
       Those two agree right up until somebody moves the port in the Viewer's Settings, and then the elevated
       verb opens a rule for a port nothing serves while leaving the served port shut -- an unreachable
       endpoint AND an inbound allow rule with no listener behind it, which is the exact inverse of what
       scoping the rule to a port was for.

       So a firewall verb resolves its port through ResolveEndpointToggle, the same call the two supervisors
       bind on, and then SAYS which plane answered. Saying it is not decoration: a verb that opens a port and
       guesses at which one silently is precisely how this defect stayed invisible for as long as it did, and
       an operator who has to be told to re-run something needs to know what the last run actually did. The
       describer is pure so the wording pins in a test rather than being discovered in the field.
       --------------------------------------------------------------------------------------------------- */

    /// <summary>
    /// Pure: what a firewall verb discloses about the port it just scoped a rule to (#2414). Three states:
    /// <list type="bullet">
    /// <item>the control plane answered and disagrees with darling.json: names both ports and what naming the rule for the file's
    /// one would have cost;</item>
    /// <item>the control plane answered and agrees: a one-line confirmation;</item>
    /// <item>the control plane could not be read: says the file's seed was used, why, and what makes it wrong.</item>
    /// </list>
    /// <paramref name="section"/> is the darling.json object name, the config_service column prefix and the CLI verb suffix at once
    /// ("mcp" gives mcp.port, config_service.mcp_port and --enable-mcp), as in <see cref="DescribeToggleOverride"/>.
    /// <paramref name="filePort"/> is passed in so the message quotes the value the caller loaded.
    /// </summary>
    internal static string DescribeFirewallPortAuthority(
        EndpointToggle toggle, string section, string surface, int filePort, string? storeUnavailableReason)
    {
        if (toggle.Origin == EndpointToggleOrigin.ControlPlane)
        {
            return toggle.PortOverridden
                ? $"Firewall: scoping the {surface} rule to port {toggle.Port} -- the CONTROL PLANE's port "
                    + $"(config.config_service.{section}_port), which is the port this endpoint actually binds. "
                    + $"darling.json says {section}.port = {filePort}, but after the first run that is only the seed: "
                    + $"a rule named for {filePort} would leave the served port closed to the LAN and hold an inbound "
                    + "allow rule open on a port nothing is listening on."
                : $"Firewall: scoping the {surface} rule to port {toggle.Port}, confirmed against the control plane "
                    + $"(config.config_service.{section}_port) -- darling.json's {section}.port agrees.";
        }

        return $"Firewall: could NOT read the control plane ({storeUnavailableReason ?? "reason unknown"}), so the "
            + $"{surface} rule is scoped to darling.json's {section}.port = {filePort}. That value is the FIRST-RUN "
            + "SEED: it is the right port on a box whose store has never been written -- the normal state at install "
            + "time, which is why this verb uses it rather than refusing -- and it is the WRONG port the moment the "
            + $"{surface} port has been changed in the Viewer's Settings or with --enable-{section}. If the endpoint "
            + "is unreachable from the LAN after this, re-run --configure-firewall once the store is up: it resolves "
            + "the effective port and moves the rule.";
    }

    /* ---------------------------------------------------------------------------------------------------
       WHERE the network block came from, and when it can change (#2479, item 6). The other half of the same
       split #2389 made visible. A network block is loaded ONCE, at start-up, and held for the process
       lifetime by design: exposure should require touching the host, and the DPAPI token is LocalMachine-
       scoped so it could not live in the store anyway. That is the right design and it is not going to
       change -- but it produces the "I enabled it and it is still loopback-bound" trap in another costume,
       because nothing said the value was frozen the moment the process started.

       #2389/#2411 fixed the seed-versus-store confusion by making the split VISIBLE rather than by removing
       it, and #2414 did the same one layer down for the firewall port. This is that treatment applied to
       the third face of the same object: the endpoint states plainly, at every start, whether a network
       block was read from the file, what it decided, and that editing darling.json now changes nothing
       until a restart. Said in BOTH modes on purpose -- the loopback line was the one that carried no
       mention of the block at all, and loopback-when-you-expected-LAN is precisely the state an operator
       is trying to diagnose.
       --------------------------------------------------------------------------------------------------- */

    /// <summary>
    /// Pure: the one-line start-up statement of where <c>{section}.network</c> came from and when it can change.
    /// <paramref name="section"/> is the darling.json object name and the CLI verb suffix at once ("mcp" gives mcp.network and
    /// --enable-mcp).
    ///
    /// <para>Three states give three different consequences and only the true one is emitted: a "restart to apply" line would be
    /// wrong for an endpoint already serving the LAN as configured.</para>
    /// </summary>
    /// <param name="section">"mcp" or "web" - the darling.json object name.</param>
    /// <param name="surface">"MCP" or "Web dashboard" - how the log names this endpoint elsewhere.</param>
    /// <param name="blockConfigured">A <c>{section}.network</c> block was present in the file.</param>
    /// <param name="exposed">This endpoint actually bound a LAN address as a result.</param>
    /// <param name="listen">The bound address, when exposed.</param>
    /// <param name="allowFrom">The source CIDR, when exposed.</param>
    internal static string DescribeNetworkBlockLifetime(
        string section,
        string surface,
        bool blockConfigured,
        bool exposed,
        string? listen,
        string? allowFrom)
    {
        /* Common to all three: what CAN be changed without a restart, so naming what cannot does not read
           as "this endpoint is immovable". The control plane really does stop and rebind this server
           live -- it just cannot touch these three fields. */
        var storeHalf =
            $" The control plane still owns whether this endpoint runs and on which port "
            + $"(config.config_service.{section}_enabled / {section}_port, moved by --enable-{section} / "
            + $"--disable-{section} or the Viewer's Settings, and applied without a restart) - it simply "
            + "cannot move where this binds, who may reach it, or what token it requires.";

        if (!blockConfigured)
        {
            return $"{surface} network exposure: darling.json has no {section}.network block, so this endpoint is "
                + "loopback-only. Adding one is a FILE edit that takes effect on the next service RESTART; there "
                + "is no store setting and no Viewer control that can expose it."
                + storeHalf;
        }

        if (exposed)
        {
            return $"{surface} network exposure: {section}.network was read from darling.json at start-up and is "
                + $"FIXED for the lifetime of this process - LAN-bound on {listen} for {allowFrom}, behind the "
                + "configured token, until the service is RESTARTED. Editing darling.json now changes nothing "
                + "until then."
                + storeHalf;
        }

        /* The trap, named. An operator who edited the block and restarted nothing sees this and has their
           answer; one who DID restart is pointed at the fail-closed reason already logged above rather than
           being told the same thing twice in different words. */
        return $"{surface} network exposure: darling.json DEFINES {section}.network, but this endpoint is bound "
            + "loopback-only. That block was read at start-up and is FIXED for the lifetime of this process, so "
            + "editing darling.json now changes nothing until the service is RESTARTED. If you just edited it to "
            + $"expose this endpoint, restart the service; if you already restarted, the {section}.network line "
            + "logged above says why the exposure was refused."
            + storeHalf;
    }
}
