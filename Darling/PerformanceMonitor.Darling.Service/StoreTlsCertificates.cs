/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Net;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// The store's TLS material as a real two-cert chain (#2117): a throwaway root CA whose key is discarded once it has signed the one
/// server leaf, and the leaf postgres serves. A single self-signed end-entity cert (its own trust anchor) fails <c>VerifyFull</c>
/// chain validation on a real Windows viewer, and a leaf under a CA root is the shape every chain engine accepts.
/// <para>Discarding the CA key is load-bearing: nothing can mint another certificate under the distributed root, so trusting
/// <c>root.crt</c> pins exactly one server identity. Rotation regenerates both.</para>
/// <para>Pure (no file I/O or logger), so tests pin the chain under Npgsql's custom-root trust semantics on every OS.</para>
/// </summary>
internal static class StoreTlsCertificates
{
    /// <summary>What postgres serves (<c>ssl_cert_file</c> takes the whole chain, leaf first), the
    /// leaf's private key, and the root the operator distributes to viewers.</summary>
    internal sealed record Generated(string ServerCertChainPem, string ServerKeyPem, string RootCertPem);

    internal static Generated Create(string hostName, IPAddress listenIp, int validityYears)
    {
        ArgumentException.ThrowIfNullOrEmpty(hostName);
        ArgumentNullException.ThrowIfNull(listenIp);

        var notBefore = DateTimeOffset.UtcNow.AddDays(-1);
        var notAfter = notBefore.AddYears(validityYears);

        using var caKey = RSA.Create(2048);
        /* The random mint tag makes every generated root's SUBJECT unique, and that uniqueness is
           load-bearing (#3557): Windows silently caches each root a TLS client ever saw into that
           user's intermediate-CA store, one entry per rotation, forever. When rotations all share
           one subject, that cached pile grows until the chain engine's subject-matched issuer walk
           fails outright — "unknown chain building error" from X509Chain.Build, measured at ~50
           cached same-subject roots, killing SslStreamCertificateContext.Create and the
           default-trust build a viewer's SslStream runs. (SKI/AKI does NOT prevent it; tested.)
           Distinct subjects mean cached copies of other rotations are never candidate issuers for
           this chain, so the pile never forms. Distinct names are also honest X.509: each rotation
           IS a different CA, and two CAs sharing a DN with different keys is the pathology. */
        var mintTag = Convert.ToHexStringLower(RandomNumberGenerator.GetBytes(4));
        var caRequest = new CertificateRequest(
            $"CN=PerformanceMonitor Darling store root ({hostName} {mintTag})", caKey, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
        /* pathLenConstraint 0: this root may sign end-entity certs only — even with the key discarded,
           the constraint documents the intent in the certificate itself. */
        caRequest.CertificateExtensions.Add(new X509BasicConstraintsExtension(true, true, 0, true));
        caRequest.CertificateExtensions.Add(new X509KeyUsageExtension(X509KeyUsageFlags.KeyCertSign, true));
        using var caCertificate = caRequest.CreateSelfSigned(notBefore, notAfter);

        using var leafKey = RSA.Create(2048);
        var leafRequest = new CertificateRequest(
            $"CN={hostName}", leafKey, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);

        var sanBuilder = new SubjectAlternativeNameBuilder();
        sanBuilder.AddIpAddress(listenIp);
        sanBuilder.AddDnsName(hostName);
        leafRequest.CertificateExtensions.Add(sanBuilder.Build());
        leafRequest.CertificateExtensions.Add(new X509BasicConstraintsExtension(false, false, 0, true));
        leafRequest.CertificateExtensions.Add(
            new X509KeyUsageExtension(X509KeyUsageFlags.DigitalSignature | X509KeyUsageFlags.KeyEncipherment, true));
        leafRequest.CertificateExtensions.Add(
            new X509EnhancedKeyUsageExtension(new OidCollection { new Oid("1.3.6.1.5.5.7.3.1") /* serverAuth */ }, false));

        var serialNumber = new byte[12];
        RandomNumberGenerator.Fill(serialNumber);
        /* The leaf's window may not exceed the issuer's — same instants, which Create() accepts. */
        using var leafCertificate = leafRequest.Create(caCertificate, notBefore, notAfter, serialNumber);

        return new Generated(
            ServerCertChainPem: leafCertificate.ExportCertificatePem() + "\n" + caCertificate.ExportCertificatePem() + "\n",
            ServerKeyPem: leafKey.ExportPkcs8PrivateKeyPem(),
            RootCertPem: caCertificate.ExportCertificatePem() + "\n");
    }
}
