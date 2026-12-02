/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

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
/// <para><b>What the callback sets.</b> Only <see cref="SslClientAuthenticationOptions.CertificateChainPolicy"/>, and
/// only for a handshake whose validation callback accepts a chain with every policy error. That is Npgsql's choice for
/// Prefer, for Require and for the Require retry that Allow makes, and it is the only way a chain failure cannot end the
/// open. The policy has downloads off and no revocation check, so the build fetches nothing. A handshake whose validation
/// callback checks the chain (VerifyCA and VerifyFull, with or without a root certificate) keeps SslStream's own policy
/// and Npgsql's own revocation mode, so a verifying open verifies exactly as it does without this class.</para>
///
/// <para><b>How the mode is read.</b> The callback asks the validation callback Npgsql installed for this very handshake,
/// the one that already folds in the connection string, every later edit of it, the root certificate settings Npgsql reads
/// from its environment and the Require retry after Allow. Nothing here parses the connection string, so the policy cannot
/// disagree with the mode the handshake runs in. A validation callback that throws, or that is missing, counts as one
/// that verifies and leaves the options untouched.</para>
///
/// <para><b>What it never sets.</b> The validation callback (Npgsql throws for a verifying mode that changes it), the
/// revocation check mode (it carries the operator's Check Certificate Revocation), and the trust store, trust mode, extra
/// store, application policy and verification flags (Npgsql's root validation and SslStream own them).</para>
/// </summary>
public static class PostgresTlsChainPolicy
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
        connection.SslClientAuthenticationOptionsCallback = ApplyChainPolicy;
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
        builder.UseSslClientAuthenticationOptionsCallback(ApplyChainPolicy);
        return builder;
    }

    /// <summary>
    /// Sets a fresh chain policy with downloads off and no revocation check when Npgsql's validation callback for this
    /// handshake accepts any chain. Otherwise leaves <paramref name="options"/> as Npgsql built it. A new policy per
    /// handshake, because SslStream adds the server's certificates to the policy it is handed and disposes them after the
    /// validation.
    /// </summary>
    internal static void ApplyChainPolicy(SslClientAuthenticationOptions options)
    {
        if (!AcceptsEveryChain(options))
        {
            return;
        }

        options.CertificateChainPolicy = new X509ChainPolicy
        {
            DisableCertificateDownloads = true,
            RevocationMode = X509RevocationMode.NoCheck,
        };
    }

    /// <summary>
    /// Whether the validation callback Npgsql put in <paramref name="options"/> accepts a handshake with no certificate and
    /// every policy error. Npgsql's trust-the-server callback answers true. Its VerifyCA and VerifyFull callbacks answer
    /// false for any error, and its root-certificate callback answers false without a certificate and a chain. Any other
    /// answer, an exception included, is read as a verifying open.
    /// </summary>
    private static bool AcceptsEveryChain(SslClientAuthenticationOptions options)
    {
        var validation = options.RemoteCertificateValidationCallback;
        if (validation is null)
        {
            return false;
        }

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
