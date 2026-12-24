/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Security.Cryptography;
using System.Text;

namespace Darling.Tests;

/// <summary>#12050: the statement fingerprint the store computes, written out here for a text that has no comment and no run of whitespace.</summary>
internal static class Fingerprints
{
    /// <summary>The first 16 bytes of the sha256 of the text, as the lowercase UUID string PostgreSQL prints for the uuid column.</summary>
    public static string Uuid(string text)
    {
        var hex = Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(text)), 0, 16).ToLowerInvariant();
        return $"{hex[..8]}-{hex[8..12]}-{hex[12..16]}-{hex[16..20]}-{hex[20..]}";
    }
}
