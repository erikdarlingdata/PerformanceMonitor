/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>
/// The client side of one SCRAM-SHA-256 exchange (RFC 5802 and 7677), without channel binding. A server message it cannot accept is an
/// <see cref="ArgumentException"/> whose text never holds the password.
/// </summary>
internal sealed class ScramSha256
{
    private const int MinIterations = 4096;
    private const int MaxIterations = 1_000_000;

    private readonly string _password;
    private readonly string _nonce;
    private readonly string _firstBare;
    private byte[]? _serverSignature;

    /// <param name="password">The password, normalized as Npgsql normalizes it.</param>
    /// <param name="nonce">A fresh random printable string without commas.</param>
    /// <param name="username">PostgreSQL ignores it here; the RFC example sends one.</param>
    public ScramSha256(string password, string nonce, string username = "")
    {
        _password = password.Normalize(NormalizationForm.FormKC);
        _nonce = nonce;
        _firstBare = $"n={username},r={nonce}";
    }

    public string ClientFirst() => "n,," + _firstBare;

    public string ClientFinal(string serverFirst)
    {
        var nonce = Attribute(serverFirst, "r=");
        var salt = Attribute(serverFirst, "s=");
        if (nonce is null || salt is null || nonce.Length <= _nonce.Length || !nonce.StartsWith(_nonce, StringComparison.Ordinal))
        {
            throw new ArgumentException("The server's SCRAM nonce does not extend the one that was sent.");
        }

        if (!int.TryParse(Attribute(serverFirst, "i="), NumberStyles.None, CultureInfo.InvariantCulture, out var iterations)
            || iterations < MinIterations || iterations > MaxIterations)
        {
            throw new ArgumentException("The server's SCRAM iteration count is outside 4096 to 1000000.");
        }

        byte[] saltBytes;
        try
        {
            saltBytes = Convert.FromBase64String(salt);
        }
        catch (FormatException)
        {
            throw new ArgumentException("The server's SCRAM salt is not base64.");
        }

        var salted = Rfc2898DeriveBytes.Pbkdf2(Encoding.UTF8.GetBytes(_password), saltBytes, iterations, HashAlgorithmName.SHA256, 32);
        var clientKey = HMACSHA256.HashData(salted, "Client Key"u8.ToArray());
        var withoutProof = "c=biws,r=" + nonce;
        var authMessage = Encoding.UTF8.GetBytes($"{_firstBare},{serverFirst},{withoutProof}");
        var proof = HMACSHA256.HashData(SHA256.HashData(clientKey), authMessage);
        for (var i = 0; i < proof.Length; i++)
        {
            proof[i] ^= clientKey[i];
        }

        _serverSignature = HMACSHA256.HashData(HMACSHA256.HashData(salted, "Server Key"u8.ToArray()), authMessage);
        return $"{withoutProof},p={Convert.ToBase64String(proof)}";
    }

    public bool VerifyServerFinal(string serverFinal) =>
        _serverSignature is not null
        && Attribute(serverFinal, "v=") is { } signature
        && string.Equals(signature, Convert.ToBase64String(_serverSignature), StringComparison.Ordinal);

    private static string? Attribute(string message, string prefix)
    {
        foreach (var part in message.Split(','))
        {
            if (part.StartsWith(prefix, StringComparison.Ordinal))
            {
                return part[prefix.Length..];
            }
        }

        return null;
    }
}
