/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Net.Security;
using System.Security.Cryptography.X509Certificates;
using Npgsql;

/* The one place the banned Npgsql constructors and options callback are used (#10270, Darling/BannedSymbols.txt). */
#pragma warning disable RS0030

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The one place a product PostgreSQL connection, data source or data source builder is constructed (#10270). The build bans
/// the Npgsql constructors and factories elsewhere, so every TLS handshake runs through <see cref="ApplyChainPolicy"/>.
/// The Exporter compiles this file by link (it defines <c>PM_EXPORTER_LINKED_POLICY</c> and the type is internal there), so
/// it reads no other Storage type.
///
/// <para>SslStream builds the server certificate's chain before it calls Npgsql's validation callback, and the default
/// policy fetches every issuer, CRL and OCSP address the certificate names, so an address that never answers holds the
/// handshake until the connect budget ends. For Prefer and Require that fetch decides nothing, because Npgsql's callback
/// returns true whatever the chain says.</para>
///
/// <para>Only <see cref="SslClientAuthenticationOptions.CertificateChainPolicy"/> is set. A handshake whose callback
/// accepts every policy error (Prefer, Require, and the Require retry after Allow) gets downloads off and no revocation
/// check. A verifying handshake (VerifyCA, VerifyFull) keeps SslStream's policy, because a download can complete the chain.
/// With exactly one configured root, the policy sets custom root trust and carries that root in the extra store as a
/// candidate issuer, and downloads stay on, so an unanswered fetch point still costs one URL retrieval timeout. A verifying
/// handshake with no configured root, or a root file holding several certificates, keeps SslStream's policy untouched. No
/// retrieval timeout is set: one short enough to prevent the wait also rejects a slow fetch point that answers.</para>
///
/// <para>A verifying handshake trusts exactly the roots Npgsql loads. SslStream hands its first build's policy errors to
/// Npgsql's root validation, which ignores them, reloads the root file, adds it to the custom trust store and extra store of
/// the very policy object it was handed, and returns its own second build (NpgsqlConnector.cs, v11.0.0, 1872-1907;
/// SslStream.Protocol.cs, v10.0.0, 1083 and 1122-1125). A root named in this policy's custom trust store would stay an
/// anchor, so a root file replaced between the probe and the handshake would leave the old root trusted next to the new one.
/// The probed root goes in the extra store instead, where it can complete a chain and never anchors one. No code here runs
/// at the verdict: Npgsql throws when a verifying mode's callback is replaced (NpgsqlConnector.cs 1190-1196).</para>
///
/// <para>The mode and the root are read from the validation callback Npgsql installed for this handshake (see
/// <see cref="ConfiguredRoot"/>), never from the connection string, so the policy cannot disagree with the mode the
/// handshake runs in. A callback that throws or is missing counts as verifying, and a root that cannot be read or is not
/// exactly one certificate counts as no root.</para>
///
/// <para>Never set: the validation callback, downloads or the retrieval timeout for a verifying handshake, the custom trust
/// store, the revocation flag, the application policy and the verification flags. The revocation mode is copied from the
/// options.</para>
/// </summary>
#if PM_EXPORTER_LINKED_POLICY
internal static class PostgresTlsChainPolicy
#else
public static class PostgresTlsChainPolicy
#endif
{
    /// <summary>Every policy error SslStream reports, set at once. Only a validation callback that ignores the chain accepts it.</summary>
    private const SslPolicyErrors EveryPolicyError =
        SslPolicyErrors.RemoteCertificateNotAvailable
        | SslPolicyErrors.RemoteCertificateNameMismatch
        | SslPolicyErrors.RemoteCertificateChainErrors;

    /// <summary>A connection for <paramref name="connectionString"/> whose TLS handshake runs <see cref="ApplyChainPolicy"/>.</summary>
    public static NpgsqlConnection CreateConnection(string connectionString)
    {
        var connection = new NpgsqlConnection(connectionString);
        var settings = new NpgsqlConnectionStringBuilder(connectionString);
        connection.SslClientAuthenticationOptionsCallback = options => ApplyChainPolicy(options, settings);
        return connection;
    }

    /// <summary>A data source for <paramref name="connectionString"/> whose every TLS handshake runs <see cref="ApplyChainPolicy"/>.</summary>
    public static NpgsqlDataSource CreateDataSource(string connectionString) =>
        CreateDataSourceBuilder(connectionString).Build();

    /// <summary>
    /// A builder for <paramref name="connectionString"/> whose data source's every TLS handshake runs
    /// <see cref="ApplyChainPolicy"/>. The caller may edit the builder's connection string and then build, because the
    /// callback decides at each handshake from what Npgsql built for it.
    /// </summary>
    public static NpgsqlDataSourceBuilder CreateDataSourceBuilder(string connectionString)
    {
        var builder = new NpgsqlDataSourceBuilder(connectionString);
        /* The builder's own settings object, read at the handshake, so an edit made after this call reaches the observer's key and its root certificate check (#12189). */
        builder.UseSslClientAuthenticationOptionsCallback(options => ApplyChainPolicy(options, builder.ConnectionStringBuilder));
        return builder;
    }

    /// <summary>
    /// Sets a fresh chain policy with downloads off and no revocation check when Npgsql's validation callback accepts any
    /// chain, and one with custom root trust and the configured root in its extra store (revocation mode as in the options)
    /// when that callback validates against exactly one root. Otherwise leaves <paramref name="options"/> as Npgsql built it.
    /// A new policy per handshake, because SslStream adds the server's certificates to it and disposes them after validation.
    /// </summary>
    internal static void ApplyChainPolicy(SslClientAuthenticationOptions options, NpgsqlConnectionStringBuilder? settings = null)
    {
        var validation = options.RemoteCertificateValidationCallback;
        if (validation is null)
        {
            return;
        }

        if (AcceptsEveryChain(validation, options))
        {
            options.CertificateChainPolicy = new X509ChainPolicy
            {
                DisableCertificateDownloads = true,
                RevocationMode = X509RevocationMode.NoCheck,
            };

            /* #12189: the server certificate the handshake received, kept for the expiry warning. Only here, because Npgsql throws when a
               verifying mode's validation callback is replaced (NpgsqlConnector.cs, v11.0.0, 1190-1196), and when any mode has a Root
               Certificate set and the callback is replaced (1197-1198). The wrapper records and then returns the callback's own verdict, so the
               handshake ends as it would without it, with the chain good, bad or missing. */
            if (settings is not null && string.IsNullOrEmpty(settings.RootCertificate))
            {
                var inner = validation;
                options.RemoteCertificateValidationCallback = (sender, certificate, chain, errors) =>
                {
                    /* The capture is best effort and the verdict is the callback's own: a certificate that cannot be copied or read (one SslStream
                       already disposed, a handle that will not parse) must not turn an accepted Prefer or Require handshake into a failed one. */
                    try
                    {
                        PostgresServerCertificateObserver.Record(settings.Host, settings.Port, certificate);
                    }
                    catch (System.Exception ex) when (ex is not System.OperationCanceledException)
                    {
                        System.Diagnostics.Debug.WriteLine($"TLS certificate capture failed and was skipped (#12189): {ex.GetType().Name}: {ex.Message}");
                    }

                    return inner(sender, certificate, chain, errors);
                };
            }

            return;
        }

        /* A verifying handshake keeps SslStream's own policy unless Npgsql validates against a root certificate it was given. */
        if (options.CertificateChainPolicy is not null || ConfiguredRoot(validation, options) is not { } root)
        {
            return;
        }

        AfterRootProbe.Value?.Invoke();

        /* The probed root is a candidate issuer in the extra store and never a trust anchor: the custom trust store stays empty, so the
           only roots the verdict trusts are the ones Npgsql adds to it when it validates (see the class summary). */
        var policy = new X509ChainPolicy
        {
            TrustMode = X509ChainTrustMode.CustomRootTrust,
            RevocationMode = options.CertificateRevocationCheckMode,
        };
        policy.ExtraStore.Add(root);
        options.CertificateChainPolicy = policy;
    }

    /// <summary>
    /// A test seam that runs between the root probe and the handoff of the policy, so a test can replace the root file there.
    /// Null in production and async-local, so a test cannot reach another test's handshake.
    /// </summary>
    internal static readonly System.Threading.AsyncLocal<System.Action?> AfterRootProbe = new();

    /// <summary>
    /// The one root certificate Npgsql validates this handshake against, or null when there is none or it cannot be known for
    /// certain. Npgsql picks the root (data source callback, connection string Root Certificate, PGSSLROOTCERT, default
    /// root.crt) and loads the file inside its callback (NpgsqlConnector.cs, v11.0.0, 1138-1143 and 1869-1908). This calls that
    /// callback twice with a scratch chain and a throwaway certificate and reads back the scratch chain's custom trust store. The
    /// second call tells certificates loaded from a file apart from the caller's (see <see cref="DisposeLoadedFromFile"/>).
    /// An unreadable file throws and a file with several certificates leaves several in the store, and both count as doubt.
    /// </summary>
    private static X509Certificate2? ConfiguredRoot(RemoteCertificateValidationCallback validation, SslClientAuthenticationOptions options)
    {
        X509Certificate2Collection? first = null;
        X509Certificate2Collection? second = null;
        try
        {
            first = ProbeRoots(validation, options, out var customRootTrust);
            if (first.Count == 0)
            {
                return null;
            }

            second = ProbeRoots(validation, options, out _);
            return first.Count == 1 && customRootTrust ? RootCopy(first[0]) : null;
        }
        catch (System.Exception ex) when (ex is not System.OperationCanceledException)
        {
            return null;
        }
        finally
        {
            DisposeLoadedFromFile(first, second);
        }
    }

    /// <summary>
    /// One copy of each probed root, keyed by SHA-256 thumbprint, shared by every handshake that probes that root. SslStream
    /// reads the extra store after <see cref="ApplyChainPolicy"/> has returned and no code here runs after the verdict, so a
    /// per-handshake copy could not be disposed. SslStream disposes only certificates it added, so a shared copy stays usable.
    /// </summary>
    private static readonly System.Collections.Concurrent.ConcurrentDictionary<string, X509Certificate2> RootCopies = new(System.StringComparer.Ordinal);

    /// <summary>The shared copy of <paramref name="probed"/>, read before the probe's own instances are disposed.</summary>
    private static X509Certificate2 RootCopy(X509Certificate2 probed)
    {
        var key = probed.GetCertHashString(System.Security.Cryptography.HashAlgorithmName.SHA256);
        if (RootCopies.TryGetValue(key, out var cached))
        {
            return cached;
        }

        var copy = X509CertificateLoader.LoadCertificate(probed.RawData);
        if (RootCopies.TryAdd(key, copy))
        {
            return copy;
        }

        /* Another handshake added the same root first: this copy was never handed out. */
        copy.Dispose();
        return RootCopies[key];
    }

    /// <summary>
    /// Calls Npgsql's root validation once with a scratch chain (downloads off, no revocation check) and returns the certificates it put in
    /// the scratch chain's custom trust store, the same instances Npgsql added.
    /// </summary>
    private static X509Certificate2Collection ProbeRoots(RemoteCertificateValidationCallback validation, SslClientAuthenticationOptions options, out bool customRootTrust)
    {
        using var scratch = new X509Chain();
        scratch.ChainPolicy.DisableCertificateDownloads = true;
        scratch.ChainPolicy.RevocationMode = X509RevocationMode.NoCheck;
        _ = validation(options, ProbeCertificate.Value, scratch, SslPolicyErrors.None);
        customRootTrust = scratch.ChainPolicy.TrustMode == X509ChainTrustMode.CustomRootTrust;
        return new X509Certificate2Collection(scratch.ChainPolicy.CustomTrustStore);
    }

    /// <summary>
    /// Disposes the certificates the two probes loaded from a root file and never the caller's. Npgsql rereads a root file at
    /// every call, so each probe gets new instances, while a root given to the builder as certificates is the same instance at
    /// every call. A certificate both probes returned is the caller's. Without both probes nothing is disposed.
    /// </summary>
    private static void DisposeLoadedFromFile(X509Certificate2Collection? first, X509Certificate2Collection? second)
    {
        if (first is null || second is null)
        {
            return;
        }

        foreach (var certificate in first)
        {
            if (!ContainsInstance(second, certificate))
            {
                certificate.Dispose();
            }
        }

        foreach (var certificate in second)
        {
            if (!ContainsInstance(first, certificate))
            {
                certificate.Dispose();
            }
        }
    }

    private static bool ContainsInstance(X509Certificate2Collection collection, X509Certificate2 certificate)
    {
        foreach (var candidate in collection)
        {
            if (ReferenceEquals(candidate, certificate))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>A self-signed certificate with no private key and no address to fetch, handed to Npgsql's root validation so it reads its root.</summary>
    private static readonly System.Lazy<X509Certificate2> ProbeCertificate = new(() =>
    {
        using var key = System.Security.Cryptography.ECDsa.Create(System.Security.Cryptography.ECCurve.NamedCurves.nistP256);
        var request = new CertificateRequest("CN=chain policy probe", key, System.Security.Cryptography.HashAlgorithmName.SHA256);
        using var created = request.CreateSelfSigned(System.DateTimeOffset.UtcNow.AddDays(-1), System.DateTimeOffset.UtcNow.AddDays(1));
        return X509CertificateLoader.LoadCertificate(created.RawData);
    });

    /// <summary>
    /// Whether the validation callback Npgsql put in <paramref name="options"/> accepts a handshake with no certificate and
    /// every policy error. Npgsql's trust-the-server callback answers true. Its VerifyCA and VerifyFull callbacks answer
    /// false for any error, and its root-certificate callback answers false without a certificate and a chain. Any other
    /// answer, an exception included, is read as a verifying open.
    /// </summary>
    private static bool AcceptsEveryChain(RemoteCertificateValidationCallback validation, SslClientAuthenticationOptions options)
    {
        try
        {
            return validation(options, null, null, EveryPolicyError);
        }
        catch (System.Exception ex) when (ex is not System.OperationCanceledException)
        {
            return false;
        }
    }
}

/// <summary>
/// #12189: the leaf certificate a monitored PostgreSQL server presented at the newest TLS handshake this process made to it,
/// keyed by host and port. <see cref="PostgresTlsChainPolicy"/> records it from the callback of a handshake that accepts
/// every chain (Prefer and Require). A verifying mode or a Root Certificate is not recorded: Npgsql refuses a replaced
/// validation callback there, so the service probes those servers once a day instead.
/// </summary>
#if PM_EXPORTER_LINKED_POLICY
internal static class PostgresServerCertificateObserver
#else
public static class PostgresServerCertificateObserver
#endif
{
    /// <summary>What was read from the certificate. The times are UTC.</summary>
    public sealed record Snapshot(
        DateTime NotBeforeUtc, DateTime NotAfterUtc, string Subject, string Issuer, string Thumbprint, DateTime SeenUtc);

    private static readonly System.Collections.Concurrent.ConcurrentDictionary<string, Snapshot> Seen = new(System.StringComparer.OrdinalIgnoreCase);

    /* Servers whose newest connection this process opened without TLS (SSL Mode Prefer or Allow, and the server did not offer it). Set by NotePlaintext, cleared by Record. */
    private static readonly System.Collections.Concurrent.ConcurrentDictionary<string, System.DateTime> Plain = new(System.StringComparer.OrdinalIgnoreCase);

    private static string Key(string? host, int port) => $"{host}:{port}";

    internal static void Record(string? host, int port, X509Certificate? certificate)
    {
        if (Read(certificate) is not { } snapshot)
        {
            return;
        }

        var key = Key(host, port);
        Seen[key] = snapshot;
        Plain.TryRemove(key, out _);
    }

    /// <summary>
    /// What <paramref name="certificate"/> says, or null for none. The callback's certificate is SslStream's own object: this reads it and keeps nothing
    /// of it but text and dates. Public for the once-a-day probe of a server whose handshake the connection does not expose (#12189).
    /// </summary>
    public static Snapshot? Read(X509Certificate? certificate)
    {
        if (certificate is null)
        {
            return null;
        }

        var leaf = certificate as X509Certificate2;
        var copy = leaf is null ? new X509Certificate2(certificate) : null;
        try
        {
            var read = leaf ?? copy!;
            return new Snapshot(
                read.NotBefore.ToUniversalTime(), read.NotAfter.ToUniversalTime(), read.Subject, read.Issuer, read.Thumbprint, System.DateTime.UtcNow);
        }
        finally
        {
            copy?.Dispose();
        }
    }

    /// <summary>
    /// A connection to <paramref name="host"/> and <paramref name="port"/> opened without TLS: forgets the certificate recorded for it, so a server that
    /// stopped offering TLS stops showing the certificate it used to (#12189).
    /// </summary>
    public static void NotePlaintext(string? host, int port)
    {
        var key = Key(host, port);
        Seen.TryRemove(key, out _);
        Plain[key] = System.DateTime.UtcNow;
    }

    /// <summary>
    /// A collection tick found its (possibly pooled) session still encrypted, so the certificate recorded for
    /// <paramref name="host"/> and <paramref name="port"/> is still the one served: moves its seen time to
    /// <paramref name="nowUtc"/> and changes nothing else (#12189). A pooled connection handshakes once, so without this a
    /// healthy server would read as stale. Nothing is recorded when none is held, and a newer handshake's record is kept.
    /// </summary>
    public static void ConfirmStillPresented(string? host, int port, System.DateTime nowUtc)
    {
        var key = Key(host, port);
        while (Seen.TryGetValue(key, out var current) && nowUtc > current.SeenUtc)
        {
            if (Seen.TryUpdate(key, current with { SeenUtc = nowUtc }, current))
            {
                return;
            }
        }
    }

    /// <summary>Whether the newest connection this process opened to <paramref name="host"/> and <paramref name="port"/> used no TLS.</summary>
    public static bool WasPlaintext(string? host, int port) => Plain.ContainsKey(Key(host, port));

    /// <summary>The newest certificate recorded for <paramref name="host"/> and <paramref name="port"/>, or null when this process has seen none.</summary>
    public static Snapshot? Get(string? host, int port) => Seen.TryGetValue(Key(host, port), out var snapshot) ? snapshot : null;

    /// <summary>Records <paramref name="snapshot"/> as if a handshake had seen it (a test seam, so a snapshot can be older than the test).</summary>
    internal static void Plant(string? host, int port, Snapshot snapshot) => Seen[Key(host, port)] = snapshot;

    /// <summary>Forgets every recorded certificate (a test seam).</summary>
    internal static void Clear()
    {
        Seen.Clear();
        Plain.Clear();
    }
}
