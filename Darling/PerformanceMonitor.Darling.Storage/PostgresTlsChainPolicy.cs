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
/// The one place a product PostgreSQL connection, data source or data source builder is constructed (#10270). The
/// build bans the Npgsql constructors and factories everywhere else, so every TLS handshake the product starts runs
/// through <see cref="ApplyChainPolicy"/>. The Exporter compiles this file by link, so it reads no other type of the
/// Storage project.
///
/// <para><b>Why a chain policy.</b> SslStream builds the server certificate's chain on this machine before it calls
/// Npgsql's validation callback. The default policy fetches every issuer, CRL and OCSP address the certificate names, and
/// an address that never answers holds the handshake until the connect budget ends. For Prefer and Require the fetch
/// decides nothing, because Npgsql's validation callback for those modes returns true whatever the chain says.</para>
///
/// <para><b>What the callback sets.</b> Only <see cref="SslClientAuthenticationOptions.CertificateChainPolicy"/>. For a
/// handshake whose validation callback accepts a chain with every policy error (Npgsql's choice for Prefer, for Require and
/// for the Require retry that Allow makes, the only way a chain failure cannot end the open) the policy has downloads off and
/// no revocation check, so the build fetches nothing. A verifying handshake (VerifyCA and VerifyFull) keeps SslStream's own
/// policy, with downloads and the operator's Check Certificate Revocation as they are, because a download can be the one
/// thing that completes the chain. When Npgsql validates against one configured root certificate, the policy sets custom root
/// trust and carries that root in the extra store as a candidate issuer, so SslStream's first chain build runs against the roots
/// of this policy and not against this machine's stores. Downloads stay on there, so a fetch point that never answers still costs that
/// handshake one URL retrieval timeout. A verifying handshake with no configured root (the system trust path), or with a root file that
/// holds more than one certificate, keeps SslStream's policy untouched, so a fetch point that never answers can hold that handshake
/// until the connect timeout. No retrieval timeout is set for either: one short enough to prevent that wait also rejects a slow fetch
/// point that does answer, and turning downloads off would reject a chain that needs a download to complete.</para>
///
/// <para><b>What a verifying handshake trusts.</b> Exactly the roots Npgsql loads when it validates, as without this class.
/// SslStream hands its first build's policy errors to Npgsql's root validation, which ignores them (it checks for a missing
/// certificate or chain, and for a name mismatch under VerifyFull), loads the root file again, adds what it loaded to the custom
/// trust store and the extra store of the very policy object it was handed, and returns the result of its own second build
/// (NpgsqlConnector.cs, v11.0.0, 1872-1907; SslStream.Protocol.cs, v10.0.0, 1083 and 1122-1125). The verdict is one build whose
/// trust anchors are the custom trust store at that moment. A root named in this policy's custom trust store would stay an anchor
/// there, so a root file replaced between the probe and the handshake would leave the old root trusted for that handshake next to
/// the new one (an OR). The probed root is carried in the extra store instead, where it can complete a chain and never anchors one,
/// so the old root is refused and the new root accepted by the first handshake that reads the new file, which is the verdict without
/// this class. No code of this class runs at the verdict: Npgsql throws when a verifying mode's validation callback is replaced
/// (NpgsqlConnector.cs 1190-1196) and the policy object has no hook.</para>
///
/// <para><b>How the mode and the root are read.</b> The callback asks the validation callback Npgsql installed for this very
/// handshake, the one that already folds in the connection string, every later edit of it, the root certificate settings Npgsql
/// reads from its environment and the Require retry after Allow. Nothing here parses the connection string, so the policy cannot
/// disagree with the mode the handshake runs in. The root is read the same way (see <see cref="ConfiguredRoot"/>). A validation
/// callback that throws, or that is missing, counts as one that verifies, and a root that cannot be read, or that is not exactly
/// one certificate, counts as no root: the options stay as Npgsql built them.</para>
///
/// <para><b>What it never sets.</b> The validation callback (Npgsql throws for a verifying mode that changes it), downloads or
/// the retrieval timeout for a verifying handshake, the custom trust store, the revocation flag, the application policy and the
/// verification flags (SslStream and Npgsql's root validation own them). Its revocation mode is copied from the options, so it
/// carries the operator's Check Certificate Revocation.</para>
///
/// <para>Public in Storage and internal in the Exporter, which compiles this file by link and defines
/// <c>PM_EXPORTER_LINKED_POLICY</c>, so the Exporter's copy is not a second public type of the same name.</para>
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
    /// Sets a fresh chain policy with downloads off and no revocation check when Npgsql's validation callback for this
    /// handshake accepts any chain, and a fresh policy with custom root trust and the configured root in its extra store
    /// (revocation mode as in the options, nothing else set) when that callback validates against exactly one root
    /// certificate. Otherwise leaves
    /// <paramref name="options"/> as Npgsql built it. A new policy per handshake, because SslStream adds the server's
    /// certificates to the policy it is handed and disposes them after the validation.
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
    /// A test seam: runs between the probe that read the root and the point where the policy is handed to the handshake, so a test can
    /// replace the root file at the one moment the two reads of the file could disagree. Null in production, and flowing with the async
    /// context of the open that set it, so a test cannot reach another test's handshake.
    /// </summary>
    internal static readonly System.Threading.AsyncLocal<System.Action?> AfterRootProbe = new();

    /// <summary>
    /// The one root certificate Npgsql validates this handshake against, or null when there is none or it cannot be known for
    /// certain. Npgsql chooses the root itself when it builds the validation callback: the data source's root certificate callback,
    /// then the connection string's Root Certificate, then PGSSLROOTCERT, then the default root.crt, and it loads the file inside
    /// the callback (NpgsqlConnector.cs, v11.0.0, 1138-1143 and 1869-1908). This calls that callback twice, each time with a scratch
    /// chain and a throwaway certificate, with downloads off and no revocation check, and reads back the roots it put in the scratch
    /// chain's custom trust store. The second call only tells the certificates loaded from a file apart from the caller's (see
    /// <see cref="DisposeLoadedFromFile"/>). The choice and the load are Npgsql's, so a root set after the builder was created, an environment root, a
    /// default root and a path that changed since the build are all read as the handshake will read them. A callback that checks the
    /// chain without a root leaves the store empty. An unreadable file makes the callback throw, and a file with several certificates
    /// leaves several in the store, and both count as doubt.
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
    /// One copy of each probed root, keyed by its SHA-256 thumbprint, shared by every handshake that probes that root. The copy goes in the
    /// policy's extra store before the handshake starts, and SslStream reads it during the chain build, after <see cref="ApplyChainPolicy"/>
    /// has returned, and no code of this class runs after the verdict, so a copy made for one handshake could not be disposed once it was
    /// judged. SslStream disposes only the extra store certificates added after the ones it was handed, so a shared copy stays usable. A root
    /// file that is replaced adds one entry for the new root, so the cache holds one certificate per distinct root this process has probed.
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
    /// Disposes the certificates the two probes loaded from a root file and never the caller's. Npgsql reads a root file again at every
    /// call, so each probe gets new instances, while a root given to the data source builder as certificates (UseRootCertificate and the
    /// root certificate callbacks) is the same instance at every call of one handshake's validation, and Npgsql validates the verdict
    /// against it. A certificate both probes returned is therefore the caller's and stays as it is. Without both probes nothing is
    /// disposed, because an instance cannot be told apart from the caller's.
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
/// #12189: the leaf certificate a monitored PostgreSQL server presented at the newest TLS handshake this process made to it, keyed by host and
/// port. <see cref="PostgresTlsChainPolicy"/> records it from the validation callback of a handshake that accepts every chain (SSL Mode Prefer
/// and Require), so it is kept when chain validation would fail and the open still goes on. A verifying mode (VerifyCA, VerifyFull) or a Root
/// Certificate is not recorded here: Npgsql refuses a replaced validation callback there and gives the handshake's certificate to nothing else, so the
/// service probes those servers once a day instead.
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
    /// A collection tick found its (possibly pooled) session to <paramref name="host"/> and <paramref name="port"/> still encrypted, so the certificate recorded
    /// for it is still the one the server serves: moves that snapshot's seen time to <paramref name="nowUtc"/> and changes nothing else (#12189). A pooled
    /// physical connection handshakes once and lives on, so the validation callback alone would leave the seen time at that one handshake and a healthy
    /// server would read as stale after the stale window. Nothing is recorded when none is held (a verifying mode, or no handshake yet), and a certificate
    /// recorded by a newer handshake in between is left as it is.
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
