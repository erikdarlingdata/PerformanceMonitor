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
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.IO.Compression;
using System.Net;
using System.Net.Sockets;
using System.Runtime.InteropServices;
using System.Runtime.Versioning;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using WindowsVacuumTick = PerformanceMonitor.Common.WindowsVacuumTick;

namespace PerformanceMonitor.Darling.Service;

public sealed partial class DarlingManagedPostgres
{
    /* ================= Opt-in network exposure (darling-network-endpoints) ================= */

    /// <summary>The store's effective bind: loopback-only (the default / a fail-closed degrade) or network-exposed.</summary>
    internal enum NetworkMode
    {
        Loopback,
        Exposed,
    }

    /// <summary>
    /// The resolved network state for one start. <see cref="Mode"/> = Exposed carries the validated bind IP, canonical CIDR, pg_hba role and
    /// cert/key paths. Loopback carries a non-null <see cref="DegradeReason"/> only for a FAIL-CLOSED degrade from an INTENDED exposure.
    /// Resolved before start so listen/ssl ride the -o override.
    /// </summary>
    internal sealed record NetworkPlan(
        NetworkMode Mode,
        string? ListenIp,
        string? Cidr,
        IReadOnlyList<string>? Roles,
        string? CertPath,
        string? KeyPath,
        string? DegradeReason)
    {
        public static NetworkPlan Loopback(string? degradeReason = null)
            => new(NetworkMode.Loopback, null, null, null, null, null, degradeReason);

        public static NetworkPlan Exposed(string listenIp, string cidr, IReadOnlyList<string> roles, string certPath, string keyPath)
            => new(NetworkMode.Exposed, listenIp, cidr, roles, certPath, keyPath, null);
    }

    /// <summary>
    /// The store's exposure decision after PURE validation. Exposed=false with a <see cref="DegradeReason"/> is a FAIL-CLOSED degrade from an
    /// intended exposure, Exposed=false with a null reason is loopback-by-default, and Exposed=true carries the validated ListenIp/Cidr/Role.
    /// </summary>
    internal sealed record NetworkExposureDecision(
        bool Exposed, string? ListenIp, string? Cidr, IReadOnlyList<string>? Roles, string? DegradeReason);

    /// <summary>
    /// PURE validation of postgres.network into a <see cref="NetworkExposureDecision"/>: no I/O and no cert generation. Degrades to loopback
    /// WITH a reason on an unparseable listen IP, a missing or invalid allowFrom CIDR or address family mismatch, a role outside
    /// {viewer, admin}, or a cert path (<paramref name="certPath"/>/<paramref name="keyPath"/>) containing whitespace (the -o string cannot
    /// nest-quote a space). Never a fatal Validate() (D-validate).
    /// </summary>
    internal static NetworkExposureDecision ResolveNetworkExposure(PostgresNetworkConfig? network, string certPath, string keyPath)
    {
        if (network is null || !DarlingNetwork.IsExposedListenAddress(network.Listen))
        {
            /* Loopback by default (no reason) — the byte-for-byte-today path. */
            return new NetworkExposureDecision(false, null, null, null, null);
        }

        var listenRaw = network.Listen!.Trim();
        if (!IPAddress.TryParse(listenRaw, out var listenIp))
        {
            return Degrade(
                $"postgres.network.listen '{network.Listen}' is not a valid IP address (use a specific IP, e.g. 192.168.1.205, or 0.0.0.0 for all interfaces)");
        }

        /* #5288: the same plain-spelling rule as the MCP and web allowFrom lists (Hosting.CidrAllowList): the
           address is four plain decimal numbers (no leading zero, no short or hex form) and carries no IPv6 zone
           index. IPNetwork.TryParse alone would read 192.168.010.0/24 as 192.168.8.0/24, and this value feeds the
           pg_hba line and the firewall rule, so the range written is the range enforced. Checked as written,
           before the host bits are masked. */
        if (string.IsNullOrWhiteSpace(network.AllowFrom)
            || !IPNetwork.TryParse(network.AllowFrom.Trim(), out var cidr)
            || !Hosting.CidrAllowList.IsPlainCidrText(network.AllowFrom.Trim()))
        {
            return Degrade(
                $"postgres.network.allowFrom '{network.AllowFrom}' is not a valid CIDR. The store takes ONE range in CIDR form "
                + "(e.g. 192.168.1.0/24, or /32 for one address), never a list. Host bits are masked, not refused "
                + "(192.168.1.5/24 means 192.168.1.0/24). Write an IPv4 address as four plain decimal numbers "
                + "(no leading zeros, no short or hex form), and leave off any IPv6 zone index (%)");
        }

        if (cidr.BaseAddress.AddressFamily != listenIp.AddressFamily)
        {
            return Degrade(
                $"postgres.network.allowFrom '{network.AllowFrom}' address family does not match listen '{listenRaw}'");
        }

        /* #2665: one rule per role, so an admin Viewer and read-only ones can reach the same store. Null
           when ANY element is unrecognised rather than keeping the ones it understood — a typo in one of two
           roles must not open the store with the other and leave somebody believing both are reachable. */
        var roles = DarlingNetwork.NormalizeNetworkRoles(network.Role);
        if (roles is null || roles.Count == 0)
        {
            return Degrade(
                $"postgres.network.role '{network.Role}' must be 'viewer', 'admin', 'sources' (external alert source logins), "
                + "or several of them (e.g. \"admin,viewer\" or \"viewer,sources\") — never the superuser");
        }

        /* The cert path rides the -o string, which cannot nest-quote a space -> a spaced path fail-DEADS
           the postmaster. Gate on it (D6) and degrade rather than ever start ssl=on with a broken path. */
        if (ContainsWhitespace(certPath) || ContainsWhitespace(keyPath))
        {
            return Degrade(
                $"the TLS cert path '{certPath}' contains whitespace, which the pg_ctl -o override cannot pass to postgres; " +
                "move postgres.dataDirectory to a space-free path to expose the store over TLS");
        }

        /* Canonical base/prefix form (IPNetwork.TryParse masked any host bits) for the pg_hba line + firewall. */
        return new NetworkExposureDecision(true, listenIp.ToString(), $"{cidr.BaseAddress}/{cidr.PrefixLength}", roles, null);

        static NetworkExposureDecision Degrade(string reason) => new(false, null, null, null, reason);
    }

    /// <summary>
    /// Validates postgres.network (<see cref="ResolveNetworkExposure"/>) and, on a valid exposure, generates the TLS cert, returning the
    /// effective <see cref="NetworkPlan"/>. NEVER throws: a cert-gen failure degrades to loopback with a reason (D6/D-validate).
    /// </summary>
    [SupportedOSPlatform("windows")]
    private NetworkPlan BuildNetworkPlan()
    {
        var certPath = Path.Combine(ParentOf(_dataDirectory), ServerCertFileName);
        var keyPath = Path.Combine(ParentOf(_dataDirectory), ServerKeyFileName);

        var decision = ResolveNetworkExposure(_config.Network, certPath, keyPath);
        if (!decision.Exposed)
        {
            return NetworkPlan.Loopback(decision.DegradeReason);
        }

        try
        {
            EnsureServerCertificate(IPAddress.Parse(decision.ListenIp!), certPath, keyPath);
        }
        catch (Exception ex)
        {
            /* Any cert-gen/write failure degrades to loopback — the network path must never throw out of
               EnsureRunningAsync (its contract is throw => service-exit), Round 4 #3. */
            return NetworkPlan.Loopback($"could not generate/read the store TLS cert ({ex.Message})");
        }

        return NetworkPlan.Exposed(decision.ListenIp!, decision.Cidr!, decision.Roles!, certPath, keyPath);
    }

    private static bool ContainsWhitespace(string value)
    {
        foreach (var c in value)
        {
            if (char.IsWhiteSpace(c))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Idempotent self-signed server cert for store TLS verify-full (D6): reuse the existing PEM pair ONLY if it loads AND its SAN still
    /// covers <paramref name="listenIp"/> (delete both to rotate), else generate a ~10-year cert with an iPAddress SAN (for verify-full by IP)
    /// and a dnsName SAN (the machine hostname, for listen=0.0.0.0 or connecting by name). Regenerating on an UNREADABLE cert avoids failing
    /// an <c>ssl=on</c> start dead. The private key is unencrypted PKCS#8 PEM (what postgres reads), hardened NON-interactive.
    /// </summary>
    [SupportedOSPlatform("windows")]
    internal void EnsureServerCertificate(IPAddress listenIp, string certPath, string keyPath)
    {
        var rootPath = RootCertificatePathFor(certPath);

        if (File.Exists(certPath) && File.Exists(keyPath))
        {
            try
            {
                using var existing = X509Certificate2.CreateFromPem(File.ReadAllText(certPath));
                if (CertificateSanCoversIp(existing, listenIp))
                {
                    /* Present + loads + the SAN covers this listen IP -> reuse (delete-to-rotate). Re-harden
                       the key every start (self-healing), same discipline as the credential files. */
                    TryHardenCredentialFile(keyPath, allowInteractiveRead: false);

                    /* #2117: a cert pair WITHOUT root.crt beside it is the legacy single self-signed
                       end-entity shape, whose critical CA=false Basic Constraints Windows' chain engine
                       refuses as its own trust anchor under Npgsql's Root Certificate custom-root trust —
                       verify-full with the printed cert fails on exactly the machines viewers run on.
                       Deliberately NOT auto-rotated: operators who worked around it via the OS trust
                       store have a WORKING setup a silent regeneration would break. Advise instead. */
                    if (!File.Exists(rootPath))
                    {
                        _logger.LogWarning(
                            "The store TLS cert at {Cert} is the legacy single self-signed shape — remote viewers using " +
                            "SSL Mode=VerifyFull with Root Certificate fail certificate-chain validation on Windows " +
                            "(#2117). To rotate to the fixed chain shape: stop the service, delete {Cert} and {Key}, " +
                            "start the service, then re-run --print-viewer-connection and redistribute the new root " +
                            "certificate to viewer machines. Viewers that imported the old cert into the OS trust " +
                            "store keep working until you rotate.",
                            certPath, certPath, keyPath);
                    }

                    return;
                }

                _logger.LogInformation(
                    "Regenerating the store TLS cert: the existing cert's SAN does not cover the current listen IP {Ip} (a listen change needs a fresh cert for verify-full).",
                    listenIp);
            }
            catch (Exception ex)
            {
                _logger.LogWarning(
                    "Regenerating the store TLS cert: the existing {Cert} could not be read ({Message}) — an unreadable cert would fail-dead an ssl=on start.",
                    certPath, ex.Message);
            }

            /* Fall through to regenerate — overwrites the files (the service account owns them). */
        }

        /* #2117: a real two-cert chain — throwaway local CA signs the leaf, the CA key is discarded
           inside Create(), postgres serves leaf+CA, and root.crt is what the operator distributes.
           See StoreTlsCertificates for why the old single self-signed shape failed verify-full. */
        var generated = StoreTlsCertificates.Create(Environment.MachineName, listenIp, ServerCertValidityYears);

        File.WriteAllText(certPath, generated.ServerCertChainPem);
        File.WriteAllText(rootPath, generated.RootCertPem);

        /* The private key is created with the store's own ACL (replacing whatever file sat at the path), so it is
           never readable through the folder's inherited access; the check below confirms the result. */
        WriteHardenedText(keyPath, generated.ServerKeyPem);
        TryHardenCredentialFile(keyPath, allowInteractiveRead: false);

        _logger.LogInformation(
            "Generated the store TLS chain (CN/DNS SAN {Host}, IP SAN {Ip}, ~{Years}yr): leaf+CA at {Cert}, distributable root at {Root}",
            Environment.MachineName, listenIp, ServerCertValidityYears, certPath, rootPath);
    }

    /// <summary>The distributable root's path — always beside the served cert (#2117). Public-key
    /// material only, so it is deliberately not hardened like the key.</summary>
    internal static string RootCertificatePathFor(string certPath)
        => Path.Combine(Path.GetDirectoryName(certPath) ?? ".", "root.crt");

    /// <summary>
    /// Whether <paramref name="certificate"/> carries an iPAddress SAN equal to <paramref name="listenIp"/>, the reuse gate for the store TLS
    /// cert (verify-full pins the IP SAN). Reads the SAN extension (OID 2.5.29.17). Pure.
    /// </summary>
    internal static bool CertificateSanCoversIp(X509Certificate2 certificate, IPAddress listenIp)
    {
        X509SubjectAlternativeNameExtension? san = null;
        foreach (var extension in certificate.Extensions)
        {
            if (!string.Equals(extension.Oid?.Value, "2.5.29.17", StringComparison.Ordinal))
            {
                continue;
            }

            /* cert.Extensions may hand back a generic X509Extension for the SAN; re-materialize the typed
               view from its raw DER when so, so EnumerateIPAddresses is always available. */
            san = extension as X509SubjectAlternativeNameExtension
                ?? new X509SubjectAlternativeNameExtension(extension.RawData);
            break;
        }

        if (san is null)
        {
            return false;
        }

        foreach (var ip in san.EnumerateIPAddresses())
        {
            if (ip.Equals(listenIp))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Builds the pg_ctl <c>-o</c> runtime-override payload (the inner string, no wrapping quotes): always
    /// <c>-p {port} -c listen_addresses=127.0.0.1</c> (loopback FIRST and forced every start, since <c>-c</c> outranks postgresql.auto.conf),
    /// the network IP appended when exposed, and the ssl trio when a cert is present. No single quotes and no spaces inside any value (Windows
    /// CRT arg parsing treats only double quotes as metacharacters, and postgres re-splits the -o payload on spaces), so cert paths are
    /// forward-slashed here and space-free-gated by the caller. Pure (D2/D6).
    /// </summary>
    internal static string BuildServerRuntimeOptions(int port, string? networkListenIp, string? sslCertFile, string? sslKeyFile)
    {
        var builder = new StringBuilder();
        builder.Append("-p ").Append(port);
        builder.Append(" -c listen_addresses=").Append(BuildListenAddresses(networkListenIp));
        builder.Append(BuildSslServerOptions(sslCertFile, sslKeyFile));
        return builder.ToString();
    }

    /// <summary>
    /// The SSL trio ("-c ssl=on -c ssl_cert_file=... -c ssl_key_file=..."), leading space included, shared with the auto.conf carry trial
    /// (#4280) so the "-c" names are not restated. Empty when either path is missing.
    /// </summary>
    internal static string BuildSslServerOptions(string? sslCertFile, string? sslKeyFile)
    {
        if (string.IsNullOrWhiteSpace(sslCertFile) || string.IsNullOrWhiteSpace(sslKeyFile))
        {
            return string.Empty;
        }

        var builder = new StringBuilder();
        builder.Append(" -c ssl=on");
        builder.Append(" -c ssl_cert_file=").Append(ToForwardSlashes(sslCertFile));
        builder.Append(" -c ssl_key_file=").Append(ToForwardSlashes(sslKeyFile));
        return builder.ToString();
    }

    /// <summary>
    /// The effective <c>listen_addresses</c> for a network bind, the SINGLE source of truth for the <c>-o</c> override and the start log.
    /// Null or empty gives <c>127.0.0.1</c>. Exactly <c>0.0.0.0</c> gives <c>0.0.0.0</c> ALONE: the IPv4 wildcard already covers 127.0.0.1
    /// for the owner connection, and Windows PG cannot also bind an explicit 127.0.0.1 on the same port (WSAEADDRINUSE). Anything else,
    /// including <c>::</c>, keeps the <c>127.0.0.1,</c> prefix so the IPv4 owner connection works (<c>::</c> binds IPv6-only on Windows).
    /// </summary>
    internal static string BuildListenAddresses(string? networkListenIp)
    {
        var listen = networkListenIp?.Trim();
        if (string.IsNullOrEmpty(listen))
        {
            return "127.0.0.1";
        }

        if (string.Equals(listen, "0.0.0.0", StringComparison.Ordinal))
        {
            return "0.0.0.0";
        }

        return $"127.0.0.1,{listen}";
    }

    private static string ToForwardSlashes(string path) => path.Replace('\\', '/');

    /// <summary>
    /// The Darling-managed pg_hba network rule: <c>hostssl darling &lt;role&gt; &lt;cidr&gt; scram-sha-256</c>. hostssl rejects a non-TLS
    /// network client. Scoped to the darling database and exactly the given role and CIDR, never <c>all</c>, never the superuser (D5/D6). Pure.
    /// </summary>
    internal static string BuildNetworkPgHbaLine(string role, string cidr)
        => $"hostssl {DatabaseName} {PgHbaRoleField(role)} {cidr} scram-sha-256";

    /// <summary>
    /// The pg_hba user field for one <c>postgres.network.role</c> token (#5654): <c>viewer</c> and <c>admin</c> map to the login roles of those
    /// names, and <c>sources</c> to <c>+darling_alert_sources</c>, the group of every registered alert source login. Anything else throws,
    /// because a pg_hba line must never fall back to <c>all</c> or a name it did not check. Pure.
    /// </summary>
    internal static string PgHbaRoleField(string token) => token switch
    {
        ViewerRoleName => QuotePgHbaName(ViewerRoleName),
        AdminRoleName => QuotePgHbaName(AdminRoleName),
        AlertSourcesNetworkToken => "+" + DarlingManagedRoles.AlertSourceGroupRoleName,
        _ => throw new ArgumentOutOfRangeException(nameof(token), token, "Not a postgres.network.role token."),
    };

    /// <summary>
    /// A role or database name as a pg_hba field (#5654): bare when plain lower-case letters, digits and underscores and not a pg_hba keyword
    /// (<c>all</c>, <c>sameuser</c>, <c>samerole</c>, <c>samegroup</c>, <c>replication</c>), double-quoted otherwise, since pg_hba reads a
    /// quoted word as a name. Same rule as the reject lines of <c>tools/provision-roles.sql</c>. Pure.
    /// </summary>
    internal static string QuotePgHbaName(string name)
        => name.Length > 0
           && name.All(c => c is (>= 'a' and <= 'z') or (>= '0' and <= '9') or '_')
           && !PgHbaKeywords.Contains(name)
            ? name
            : "\"" + name.Replace("\"", "\"\"", StringComparison.Ordinal) + "\"";

    /// <summary>The <c>postgres.network.role</c> token that admits every external alert source login (#5654).</summary>
    internal const string AlertSourcesNetworkToken = "sources";

    /// <summary>
    /// The network roles the managed pg_hba block writes a line for (#5654): <paramref name="roles"/> as configured, less
    /// <see cref="AlertSourcesNetworkToken"/> unless <paramref name="groupExtras"/> was read and is empty. Null means the members could not
    /// be read. Pure.
    /// </summary>
    internal static IReadOnlyList<string> AdmittedNetworkRoles(IReadOnlyList<string> roles, IReadOnlyList<string>? groupExtras)
    {
        if (groupExtras is { Count: 0 })
        {
            return roles;
        }

        var admitted = new List<string>();
        foreach (var role in roles)
        {
            if (!string.Equals(role, AlertSourcesNetworkToken, StringComparison.Ordinal))
            {
                admitted.Add(role);
            }
        }

        return admitted;
    }

    /// <summary>
    /// The managed pg_hba block for every admitted role (#2665): one <c>hostssl</c> line each, in the order
    /// <see cref="DarlingNetwork.NormalizeNetworkRoles"/> settled on, so a reordering does not rewrite and reload. Each line names exactly one
    /// role and one CIDR, never <c>all</c>, never the superuser (D5/D6). The lines live INSIDE the managed block, so tightening
    /// <c>allowFrom</c> narrows all of them, which a hand-added line outside the markers would not.
    /// </summary>
    internal static string BuildNetworkPgHbaLines(IReadOnlyList<string> roles, string cidr)
        => string.Join("\n", roles.Select(role => BuildNetworkPgHbaLine(role, cidr)));

    /// <summary>
    /// Whether the live pg_hba.conf needs reconciling (darling-network-endpoints): true when there is a rule to apply
    /// (<paramref name="desiredLine"/> non-null) OR the file still carries a managed block to remove (<see cref="PgHbaBeginMarker"/>). False for a
    /// store never exposed, so an untouched operator pg_hba is not normalized by <see cref="ReconcilePgHba"/>. Pure.
    /// </summary>
    public static bool NeedsPgHbaReconcile(string current, string? desiredLine)
        => desiredLine is not null
        || (current is not null && current.Contains(PgHbaBeginMarker, StringComparison.Ordinal));

    /// <summary>
    /// Pure marked-block reconcile for pg_hba.conf (D5): returns <paramref name="existing"/> with the block between
    /// <see cref="PgHbaBeginMarker"/> and <see cref="PgHbaEndMarker"/> set to <paramref name="desiredRuleLine"/>, or REMOVED when null or empty.
    /// Every non-marked line is kept verbatim and a narrowing CIDR REPLACES the block. The desired text may be several newline-separated
    /// rules (#2665, <see cref="BuildNetworkPgHbaLines"/>).
    /// </summary>
    public static string ReconcilePgHba(string existing, string? desiredRuleLine)
    {
        existing ??= string.Empty;
        var normalized = existing.Replace("\r\n", "\n", StringComparison.Ordinal).Replace('\r', '\n');
        var lines = normalized.Split('\n');

        var kept = new List<string>(lines.Length);
        var insideBlock = false;
        foreach (var line in lines)
        {
            var trimmed = line.Trim();
            if (string.Equals(trimmed, PgHbaBeginMarker, StringComparison.Ordinal))
            {
                insideBlock = true;
                continue;
            }

            if (string.Equals(trimmed, PgHbaEndMarker, StringComparison.Ordinal))
            {
                insideBlock = false;
                continue;
            }

            if (!insideBlock)
            {
                kept.Add(line);
            }
        }

        /* Drop trailing blank lines so re-runs don't accumulate whitespace (idempotency). */
        while (kept.Count > 0 && string.IsNullOrWhiteSpace(kept[^1]))
        {
            kept.RemoveAt(kept.Count - 1);
        }

        var result = new StringBuilder();
        foreach (var line in kept)
        {
            result.Append(line).Append('\n');
        }

        if (!string.IsNullOrWhiteSpace(desiredRuleLine))
        {
            result.Append('\n');
            result.Append(PgHbaBeginMarker).Append('\n');
            result.Append(desiredRuleLine!.Trim()).Append('\n');
            result.Append(PgHbaEndMarker).Append('\n');
        }

        return result.ToString();
    }

    /// <summary>
    /// <paramref name="existing"/> pg_hba text with the alert sources line (user field <c>+darling_alert_sources</c>) taken out of the managed
    /// block (#5654). A block left empty is removed. <c>Removed</c> is false, with the text unchanged, when the block holds no such line. Pure.
    /// </summary>
    internal static (string Text, bool Removed) RemoveAlertSourcePgHbaLine(string existing)
    {
        existing ??= string.Empty;
        var field = PgHbaRoleField(AlertSourcesNetworkToken);
        var kept = new List<string>();
        var removed = false;
        var insideBlock = false;
        foreach (var line in existing.Replace("\r\n", "\n", StringComparison.Ordinal).Replace('\r', '\n').Split('\n'))
        {
            var trimmed = line.Trim();
            if (string.Equals(trimmed, PgHbaBeginMarker, StringComparison.Ordinal))
            {
                insideBlock = true;
                continue;
            }

            if (string.Equals(trimmed, PgHbaEndMarker, StringComparison.Ordinal))
            {
                insideBlock = false;
                continue;
            }

            if (insideBlock && trimmed.Length > 0)
            {
                var fields = trimmed.Split((char[]?)null, StringSplitOptions.RemoveEmptyEntries);
                if (fields.Length > 2 && string.Equals(fields[2], field, StringComparison.Ordinal))
                {
                    removed = true;
                }
                else
                {
                    kept.Add(trimmed);
                }
            }
        }

        return removed ? (ReconcilePgHba(existing, kept.Count == 0 ? null : string.Join("\n", kept)), true) : (existing, false);
    }

    /// <summary>
    /// Takes the alert sources line out of the live pg_hba.conf at once (#5654), for the add and rotate verbs when
    /// <c>darling_alert_sources</c> has members besides the source logins: rewrites the file (<see cref="RemoveAlertSourcePgHbaLine"/>) and
    /// reloads through <paramref name="connection"/>. Returns null on success or when the line was not there, else why it could not be done
    /// (the line then stays live until the next service start).
    /// </summary>
    internal static async Task<string?> DropAlertSourcePgHbaLineAsync(string dataDirectory, NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        try
        {
            var hbaPath = Path.Combine(dataDirectory, "pg_hba.conf");
            if (!File.Exists(hbaPath))
            {
                return $"{hbaPath} was not found";
            }

            var current = await File.ReadAllTextAsync(hbaPath, cancellationToken);
            var (updated, removed) = RemoveAlertSourcePgHbaLine(current);
            if (!removed)
            {
                return null;
            }

            await File.WriteAllTextAsync(hbaPath, updated, cancellationToken);
            await using var reload = new NpgsqlCommand("SELECT pg_catalog.pg_reload_conf()", connection) { CommandTimeout = ServiceCommandDeadlines.BootstrapSeconds };
            await reload.ExecuteScalarAsync(cancellationToken);
            return null;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return ex.Message;
        }
    }

    /// <summary>
    /// #5654: runs the network reconcile again after the role provisioning that follows the bootstrap, when the first pass left the alert
    /// sources pg_hba line out because <c>darling_alert_sources</c> had extra members. Provisioning revokes the extras it can. Never throws.
    /// </summary>
    [SupportedOSPlatform("windows")]
    internal async Task ReconcileNetworkAfterRoleProvisioningAsync(CancellationToken cancellationToken)
    {
        if (_alertSourceLineRerun is not { } rerun)
        {
            return;
        }

        _alertSourceLineRerun = null;
        await ReconcileNetworkAsync(rerun.BinDirectory, rerun.Plan, rerun.OwnerConnectionString, cancellationToken);
    }

    /// <summary>
    /// Reconciles the LIVE server's network access to <paramref name="plan"/> (D5), symmetric and fail-closed: rewrites the pg_hba marked block,
    /// reloads (exit-checked), verifies the rule took via <c>pg_hba_file_rules</c> (a reload returns 0 for mere SIGHUP delivery even if a
    /// malformed file is rejected), guards an ADOPTED server whose listen_addresses cannot change without a restart the service will not
    /// perform, and best-effort (dis)installs the firewall rule. NEVER throws, because a throw would abort the bootstrap, whose contract is
    /// throw => service exit.
    /// </summary>
    [SupportedOSPlatform("windows")]
    private async Task ReconcileNetworkAsync(
        string binDirectory, NetworkPlan plan, string ownerConnectionString, CancellationToken cancellationToken)
    {
        try
        {
            var exposed = plan.Mode == NetworkMode.Exposed;

            /* #5654: the +darling_alert_sources line admits every member of the group at any depth, so it is written only
               while those members are exactly the registered, marked source logins. Any other member (one the provisioning
               step could not revoke, or one that could not be read) leaves the line out, and the rest of the block stays. */
            _alertSourceLineRerun = null;
            IReadOnlyList<string> leftOut = Array.Empty<string>();
            if (exposed && plan.Roles!.Contains(AlertSourcesNetworkToken, StringComparer.Ordinal))
            {
                var fullPlan = plan;
                IReadOnlyList<string>? extras;
                try
                {
                    await using var connection = PostgresTlsChainPolicy.CreateConnection(DarlingStoreConnection.WithApplicationName(
                        DarlingStoreConnection.PinSessionTimeZoneUtc(ownerConnectionString), ServiceApplicationName));
                    await connection.OpenAsync(cancellationToken);
                    extras = await DarlingManagedRoles.ReadAlertSourceGroupExtrasAsync(connection, cancellationToken);
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    _logger.LogWarning("Could not read the members of {Group} ({Message}), so the pg_hba line for alert sources is left out on this start.",
                        DarlingManagedRoles.AlertSourceGroupRoleName, ex.Message);
                    extras = null;
                }

                if (extras is { Count: > 0 })
                {
                    _logger.LogWarning(
                        "The pg_hba line for alert sources is left out: {Group} also has these members, directly or through a source login, which are not registered alert source logins and could not be revoked: {Roles}. Revoke them as a superuser; the next start checks again.",
                        DarlingManagedRoles.AlertSourceGroupRoleName, string.Join(", ", extras));
                    _alertSourceLineRerun = (binDirectory, fullPlan, ownerConnectionString);
                }

                plan = plan with { Roles = AdmittedNetworkRoles(plan.Roles!, extras) };
                leftOut = fullPlan.Roles!.Where(role => !plan.Roles!.Contains(role, StringComparer.Ordinal)).ToArray();
            }

            var desiredLine = exposed ? BuildNetworkPgHbaLines(plan.Roles!, plan.Cidr!) : null;

            var hbaPath = Path.Combine(_dataDirectory, "pg_hba.conf");
            if (!File.Exists(hbaPath))
            {
                if (exposed)
                {
                    _logger.LogWarning("pg_hba.conf not found at {Path} — cannot apply the network access rule", hbaPath);
                }

                return;
            }

            var current = await File.ReadAllTextAsync(hbaPath, cancellationToken);

            /* Byte-for-byte today's behavior: a never-exposed store (no managed block) that is not being
               exposed needs NO reconcile — do not even normalize/rewrite pg_hba (ReconcilePgHba would trim
               CRLF + trailing blanks and trigger a spurious write + reload + verify + firewall spawn on a
               store the operator never opted into). A disable EDGE (marker still present) or an exposure to
               apply (desiredLine non-null) both return true and run the full reconcile below. */
            if (!NeedsPgHbaReconcile(current, desiredLine))
            {
                return;
            }

            var updated = ReconcilePgHba(current, desiredLine);
            var changed = !string.Equals(current, updated, StringComparison.Ordinal);
            if (changed)
            {
                await File.WriteAllTextAsync(hbaPath, updated, cancellationToken);
                var reloadPgCtl = Path.Combine(binDirectory, "pg_ctl.exe");
                var (reloadCode, reloadOutput) = await RunToolAsync(
                    reloadPgCtl,
                    $"reload -D \"{_dataDirectory}\"",
                    s_statusTimeout,
                    cancellationToken);
                if (reloadCode != 0)
                {
                    _logger.LogCritical(
                        "pg_ctl reload failed (exit {ExitCode}, {ExitCodeMeaning}) after updating pg_hba.conf — the network access change may not be live: {Output}{Diagnosis}",
                        reloadCode,
                        DarlingToolExitCode.Describe(reloadCode),
                        DarlingToolExitCode.FormatOutput(reloadOutput, reloadCode),
                        DarlingToolExitCode.Diagnose(reloadCode, reloadPgCtl));
                }
            }

            /* Verify the live rules match intent (reload can report success on a rejected malformed file). */
            await VerifyPgHbaAsync(ownerConnectionString, plan, leftOut, changed, cancellationToken);

            /* Adopted server: we did not start it, so the -o listen_addresses/ssl override never applied.
               If its live listener cannot satisfy the desired exposure, say so loud and do not claim exposed. */
            if (!_startedByThisProcess)
            {
                await GuardAdoptedListenAsync(ownerConnectionString, plan, cancellationToken);
            }

            /* Defense-in-depth firewall rule (the boundary is pg_hba + TLS). CHECKED, never written (#1771):
               an exposed store reports a missing rule, and a disable EDGE (we just removed the block) reports
               the now-stale rule, each naming the elevated command. A store that was never exposed touches the
               firewall not at all (the early return above). */
            await CheckStoreFirewallAsync(exposed, exposed ? plan.Cidr : null, cancellationToken);
        }
        catch (OperationCanceledException)
        {
            /* Shutdown mid-reconcile — the store still runs loopback-safe; nothing to clean up. */
        }
        catch (Exception ex)
        {
            /* Round 4 #3: never let a network reconcile failure abort the bootstrap. */
            _logger.LogCritical(ex, 
                "Store network reconcile failed ({Message}) — the store keeps running; verify pg_hba.conf / listen_addresses by hand.",
                ex.Message);
        }
    }

    /// <summary>What the exposed-store check of the live pg_hba rules found (#2665, #5654).</summary>
    internal enum PgHbaVerdict
    {
        /// <summary>Every admitted role has a live rule and no left-out role has one.</summary>
        Ok,

        /// <summary>An admitted role has no live rule.</summary>
        AdmittedRoleMissing,

        /// <summary>A role this start left out of the block (the alert sources line) still has a live rule.</summary>
        LeftOutRoleLive,
    }

    /// <summary>
    /// The exposed-store verdict from the counts <see cref="VerifyPgHbaAsync"/> reads (#5654): admitted roles with a live rule against how many
    /// were admitted, and left-out roles with a live rule. A live left-out role fails first, so a block with no line at all is checked for
    /// the line it must not have, not passed on zero of zero. Pure.
    /// </summary>
    internal static PgHbaVerdict ExposedPgHbaVerdict(int admitted, long admittedLive, int leftOut, long leftOutLive)
        => leftOut > 0 && leftOutLive > 0 ? PgHbaVerdict.LeftOutRoleLive
            : admittedLive < admitted ? PgHbaVerdict.AdmittedRoleMissing
            : PgHbaVerdict.Ok;

    /// <summary>
    /// Confirms the live pg_hba rules match intent via <c>pg_hba_file_rules</c>: no parse error, and a hostssl rule for EVERY admitted network
    /// role when exposed or for none when loopback (#2665). A mismatch is logged critical, since Postgres may reject the SIGHUP'd file.
    /// A query failure degrades to a warning.
    /// </summary>
    private async Task VerifyPgHbaAsync(
        string ownerConnectionString, NetworkPlan plan, IReadOnlyList<string> leftOut, bool reloaded, CancellationToken cancellationToken)
    {
        var exposed = plan.Mode == NetworkMode.Exposed;
        try
        {
            await using var connection = PostgresTlsChainPolicy.CreateConnection(DarlingStoreConnection.PinSessionTimeZoneUtc(ownerConnectionString));
            await connection.OpenAsync(cancellationToken);

            await using (var errors = new NpgsqlCommand(
                "SELECT count(*) FROM pg_hba_file_rules WHERE error IS NOT NULL", connection) { CommandTimeout = ServiceCommandDeadlines.BootstrapSeconds })
            {
                var errorCount = Convert.ToInt64(await errors.ExecuteScalarAsync(cancellationToken) ?? 0L);
                if (errorCount > 0)
                {
                    _logger.LogCritical(
                        "pg_hba.conf has {Count} rule(s) Postgres could not parse (pg_hba_file_rules.error) — the live network access may not match intent; check {Path}",
                        errorCount, Path.Combine(_dataDirectory, "pg_hba.conf"));
                    return;
                }
            }

            long present;
            if (exposed)
            {
                /* EVERY admitted role must be live, not just one (#2665): a rule that failed to apply for the
                   second role leaves those clients locked out while the exposure looks healthy.

                   Counting DISTINCT ROLE NAMES rather than matching ROWS, because rows do not answer the
                   question. `count(*) ... WHERE user_name && $2` is satisfied by two rules naming the SAME
                   role, and that is the expected shape on an upgraded box: #2665's own workaround was a
                   hand-added second hostssl line outside the markers, which ReconcilePgHba deliberately
                   preserves. Such a file with a stale viewer line and no live admin rule counts 2 of 2 and
                   passes, which is precisely the failure this check exists to catch. Unnesting and counting
                   distinct names is >= Roles.Count only when every admitted role really has a rule. */
                await using var command = new NpgsqlCommand(
                    "SELECT count(DISTINCT u) FROM pg_hba_file_rules AS r, unnest(r.user_name) AS u "
                    + "WHERE r.type = 'hostssl' AND $1 = ANY(r.database) AND u = ANY($2::text[])",
                    connection) { CommandTimeout = ServiceCommandDeadlines.BootstrapSeconds };
                command.Parameters.AddWithValue(DatabaseName);
                command.Parameters.AddWithValue(plan.Roles!.Select(PgHbaRoleField).ToArray());
                present = Convert.ToInt64(await command.ExecuteScalarAsync(cancellationToken) ?? 0L);

                /* #5654: a role this start left out (the alert sources line, while the group has other members) must have
                   no live rule. With every configured role left out the admitted count is zero, so this is the check that
                   says something there. */
                long leftOutLive = 0;
                if (leftOut.Count > 0)
                {
                    command.Parameters[1].Value = leftOut.Select(PgHbaRoleField).ToArray();
                    leftOutLive = Convert.ToInt64(await command.ExecuteScalarAsync(cancellationToken) ?? 0L);
                }

                var verdict = ExposedPgHbaVerdict(plan.Roles!.Count, present, leftOut.Count, leftOutLive);
                if (verdict == PgHbaVerdict.LeftOutRoleLive)
                {
                    _logger.LogCritical(
                        "pg_hba verification: a live 'hostssl {Db} <role> {Cidr}' rule still admits '{Roles}', which this start left out of the managed block — check {Path} for a line outside the markers",
                        DatabaseName, plan.Cidr, string.Join(", ", leftOut), Path.Combine(_dataDirectory, "pg_hba.conf"));
                    return;
                }

                if (verdict == PgHbaVerdict.AdmittedRoleMissing)
                {
                    _logger.LogCritical(
                        "pg_hba verification: only {Present} of the {Expected} configured role(s) '{Roles}' have a live 'hostssl {Db} <role> {Cidr} scram-sha-256' rule after reload — the store is not accepting network clients as intended",
                        present, plan.Roles!.Count, string.Join(", ", plan.Roles!), DatabaseName, plan.Cidr);
                    return;
                }

                _logger.LogInformation(
                    "Store network access reconciled: exposed to {Cidr} as '{Roles}' over TLS (pg_hba {Verb}).",
                    plan.Cidr, string.Join(", ", plan.Roles!), reloaded ? "reloaded + verified" : "already current");
            }
            else
            {
                /* Disable: no Darling-managed hostssl rule (darling database, viewer/admin) should remain. */
                await using var command = new NpgsqlCommand(
                    "SELECT count(*) FROM pg_hba_file_rules WHERE type = 'hostssl' AND $1 = ANY(database) AND (user_name && ARRAY['viewer','admin'])",
                    connection) { CommandTimeout = ServiceCommandDeadlines.BootstrapSeconds };
                command.Parameters.AddWithValue(DatabaseName);
                present = Convert.ToInt64(await command.ExecuteScalarAsync(cancellationToken) ?? 0L);

                if (present > 0)
                {
                    _logger.LogCritical(
                        "pg_hba verification: a Darling hostssl rule is STILL live after the disable reconcile — network auth may not be closed; check {Path}",
                        Path.Combine(_dataDirectory, "pg_hba.conf"));
                    return;
                }

                _logger.LogInformation(
                    "Store network access reconciled: loopback-only (pg_hba {Verb}).",
                    reloaded ? "reloaded + verified" : "already current");
            }
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger.LogWarning("Could not verify pg_hba via pg_hba_file_rules ({Message}) — assuming the file write took", ex.Message);
        }
    }

    /// <summary>
    /// For an ADOPTED server the -o listen_addresses override never applied, so its live binding is whatever its operator started it with.
    /// An exposed plan needs the network IP live in <c>SHOW listen_addresses</c> (else LogCritical, since the pg_hba rule is in place but the
    /// port is not bound). A disable on a still-wide adopted listener is a warning (auth closed, port bound until the operator restarts).
    /// </summary>
    private async Task GuardAdoptedListenAsync(string ownerConnectionString, NetworkPlan plan, CancellationToken cancellationToken)
    {
        try
        {
            await using var connection = PostgresTlsChainPolicy.CreateConnection(DarlingStoreConnection.PinSessionTimeZoneUtc(ownerConnectionString));
            await connection.OpenAsync(cancellationToken);
            await using var command = new NpgsqlCommand("SHOW listen_addresses", connection) { CommandTimeout = ServiceCommandDeadlines.BootstrapSeconds };
            var liveListen = await command.ExecuteScalarAsync(cancellationToken) as string ?? string.Empty;

            if (plan.Mode == NetworkMode.Exposed)
            {
                if (!LiveListenIncludes(liveListen, plan.ListenIp!))
                {
                    _logger.LogCritical(
                        "Adopted Postgres listen_addresses is '{Live}', which does not include the requested {Ip}. This service will not restart a server it did not start, so the network listener is NOT active — the pg_hba rule is in place but the port is not bound. Restart your postmaster to apply, or let the service own the cluster.",
                        liveListen, plan.ListenIp);
                }
            }
            else if (LiveListenHasNonLoopback(liveListen))
            {
                _logger.LogWarning(
                    "Adopted Postgres listen_addresses is '{Live}' (wider than loopback). The network AUTH path is closed (pg_hba rule removed), but the TCP port stays bound until you restart your postmaster.",
                    liveListen);
            }
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger.LogWarning("Could not read the adopted server's listen_addresses ({Message})", ex.Message);
        }
    }

    private static bool LiveListenIncludes(string liveListenAddresses, string ip)
    {
        foreach (var token in liveListenAddresses.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
        {
            if (string.Equals(token, ip, StringComparison.Ordinal)
                || string.Equals(token, "*", StringComparison.Ordinal)
                || string.Equals(token, "0.0.0.0", StringComparison.Ordinal))
            {
                return true;
            }
        }

        return false;
    }

    private static bool LiveListenHasNonLoopback(string liveListenAddresses)
    {
        foreach (var token in liveListenAddresses.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
        {
            var isLoopback =
                string.Equals(token, "localhost", StringComparison.OrdinalIgnoreCase)
                || (IPAddress.TryParse(token, out var ip)
                    && ip.AddressFamily == AddressFamily.InterNetwork
                    && ip.GetAddressBytes()[0] == 127);
            if (!isLoopback)
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>The scoped store firewall rule name (idempotent by DisplayName), port-specific.
    /// <c>internal static</c> so the elevated <c>--configure-firewall</c> verb creates the SAME rule this
    /// checks for, from darling.json alone and without a running store (#1771).</summary>
    internal static string StoreFirewallRuleName(int port) => $"PerformanceMonitor Darling store (port {port})";

    /// <summary>
    /// PowerShell single-quoted literal. Inside <c>'…'</c> PowerShell expands nothing, so the one metacharacter is the quote, escaped by
    /// doubling. PowerShell reads FIVE characters as a single quote (U+0027, U+2018, U+2019, U+201A, U+201B), so all five are doubled, as in
    /// the PowerShell SDK's <c>CodeGeneration.EscapeSingleQuotedStringContent</c>. Every value the firewall builders interpolate goes through
    /// this (#1646).
    /// <para><c>internal</c> so <see cref="DarlingFirewallCheck.BuildProbeCommand"/> escapes the rule name through this one helper (#1771).</para>
    /// </summary>
    internal static string SingleQuotedPowerShell(string value)
    {
        var quoted = new StringBuilder(value.Length + 2);
        quoted.Append('\'');
        foreach (var c in value)
        {
            quoted.Append(c);
            if (c is '\'' or '‘' or '’' or '‚' or '‛')
            {
                quoted.Append(c);
            }
        }

        return quoted.Append('\'').ToString();
    }

    /// <summary>Idempotent-named enable command (remove-by-name then add), the scoped command the docs lead with (D1). Pure.
    ///
    /// <para>#5288: <paramref name="remoteCidr"/> is ONE CIDR or the canonical comma-joined list (<c>CidrAllowList.ToString()</c>). Each
    /// element is single-quoted on its own and joined by <c>,</c> with no spaces, PowerShell's array syntax for <c>-RemoteAddress</c>. An EMPTY
    /// element (blank, doubled or trailing comma) throws <see cref="ArgumentException"/> instead of emitting <c>''</c>, because a rule scoped by
    /// a quietly dropped entry hides a typo. An element holding a character outside an address and prefix length throws as well. Parsing and
    /// trimming belong to <see cref="Hosting.CidrAllowList"/> (#1646).</para></summary>
    internal static string BuildFirewallEnableCommand(string ruleName, int port, string remoteCidr)
        => $"Remove-NetFirewallRule -DisplayName {SingleQuotedPowerShell(ruleName)} -ErrorAction SilentlyContinue; " +
           $"New-NetFirewallRule -DisplayName {SingleQuotedPowerShell(ruleName)} -Direction Inbound -Action Allow -Protocol TCP -LocalPort {port} -RemoteAddress {QuotedRemoteAddressList(remoteCidr)} | Out-Null";

    /// <summary>#5288: the <c>-RemoteAddress</c> value for <see cref="BuildFirewallEnableCommand"/>: each comma-separated element through
    /// <see cref="SingleQuotedPowerShell"/>, joined by <c>,</c>. Throws <see cref="ArgumentException"/> on an empty element or one holding a
    /// character outside <c>[0-9A-Fa-f:./]</c> rather than quoting it.</summary>
    private static string QuotedRemoteAddressList(string remoteCidr)
    {
        ArgumentNullException.ThrowIfNull(remoteCidr);

        var elements = remoteCidr.Split(',');
        for (var i = 0; i < elements.Length; i++)
        {
            if (string.IsNullOrWhiteSpace(elements[i]))
            {
                throw new ArgumentException(
                    "The firewall -RemoteAddress list has an empty element (a blank value, a doubled comma or a " +
                    "trailing comma); refusing to emit an empty -RemoteAddress.",
                    nameof(remoteCidr));
            }

            foreach (var c in elements[i])
            {
                if (c is not ((>= '0' and <= '9') or (>= 'A' and <= 'F') or (>= 'a' and <= 'f') or ':' or '.' or '/'))
                {
                    throw new ArgumentException(
                        $"The firewall -RemoteAddress list element {i + 1} holds a character outside an address and " +
                        "prefix length (0-9, A-F, ':', '.', '/'); refusing to emit it.",
                        nameof(remoteCidr));
                }
            }

            elements[i] = SingleQuotedPowerShell(elements[i]);
        }

        return string.Join(",", elements);
    }

    /// <summary>
    /// Idempotent-named disable command (remove-by-name). Deliberately NOT `-ErrorAction SilentlyContinue`: it hides the error output but the
    /// cmdlet failure still makes powershell.exe exit 1, so removing an already-absent rule logged "Could not remove the firewall rule
    /// automatically (exit 1: )" on every shutdown. ObjectNotFound is swallowed, while any OTHER failure (access denied leaves a stale allow
    /// rule) rethrows so the caller warns with a real message. A caught error leaves the exit state non-zero, hence the exit 0.
    /// </summary>
    internal static string BuildFirewallDisableCommand(string ruleName)
        => $"try {{ Remove-NetFirewallRule -DisplayName {SingleQuotedPowerShell(ruleName)} -ErrorAction Stop }} " +
           $"catch {{ if ($_.CategoryInfo.Category -ne 'ObjectNotFound') {{ throw }} }}; exit 0";

    /// <summary>
    /// Removes EVERY rule matching a DisplayName wildcard, how the elevated verb clears one surface's rules for ALL ports before ensuring the
    /// current one (#1771). The port lives in the rule NAME, so a port change strands the old rule, which only a wildcard sweep reaches.
    /// <para>Shaped like <see cref="BuildFirewallDisableCommand"/> (catch ObjectNotFound, rethrow anything else) for the same exit-1 reason.</para>
    /// <para>A COMPLETE command, not a fragment: the trailing <c>exit 0</c> would terminate the shell before a command concatenated after it.
    /// Callers MUST pass a wildcard from <see cref="DarlingFirewallCheck.SurfaceRuleWildcard"/>, never an operator-supplied string.</para>
    /// </summary>
    internal static string BuildFirewallSweepCommand(string displayNameWildcard)
        => $"try {{ Remove-NetFirewallRule -DisplayName {SingleQuotedPowerShell(displayNameWildcard)} -ErrorAction Stop }} " +
           $"catch {{ if ($_.CategoryInfo.Category -ne 'ObjectNotFound') {{ throw }} }}; exit 0";

    /// <summary>Last (rule, verdict) reported, so a repeated network reconcile restates a steady firewall
    /// state at most once (<see cref="DarlingFirewallCheck.ShouldReport"/>).</summary>
    private string? _lastFirewallRule;

    private FirewallRuleVerdict? _lastFirewallVerdict;

    /// <summary>
    /// Read-only firewall VERIFICATION for the store's scoped rule (#1771). The service account cannot add or remove the rule, so the
    /// elevated installer creates it and the service only reports. The firewall is defense-in-depth, NOT the boundary (pg_hba and TLS are),
    /// so a check that cannot run NEVER fails startup.
    /// </summary>
    [SupportedOSPlatform("windows")]
    private async Task CheckStoreFirewallAsync(bool exposed, string? cidr, CancellationToken cancellationToken)
        => (_lastFirewallRule, _lastFirewallVerdict) = await DarlingFirewallCheck.CheckAsync(
            StoreFirewallRuleName(_config.Port), _config.Port, exposed, cidr,
            _lastFirewallRule, _lastFirewallVerdict, _logger, cancellationToken);
}
