/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Security.Cryptography;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// The install id (#4961) in every Extended Events session name an install makes, so installs do not collide. Lite keeps it in a file,
/// Darling in the store. Exactly eight lowercase hex digits, checked on every load. A failing value is replaced. Lowercase only:
/// on a case-sensitive collation another case names a different session.
/// </summary>
public static class InstallId
{
    /// <summary>The number of characters in an id.</summary>
    public const int Length = 8;

    /// <summary>
    /// True when <paramref name="id"/> is exactly <see cref="Length"/> lowercase hex digits: not null, no padding or line
    /// ending (a pattern anchored with <c>$</c> would let a trailing newline through), and no digit or letter from another
    /// script (<c>char.IsDigit</c> would).
    /// </summary>
    public static bool IsValid(string? id)
    {
        if (id is null || id.Length != Length)
        {
            return false;
        }

        foreach (var c in id)
        {
            if (!(c is >= '0' and <= '9' || c is >= 'a' and <= 'f'))
            {
                return false;
            }
        }

        return true;
    }

    /// <summary>
    /// A new random id, from the cryptographic generator rather than <see cref="Random"/>: two installs that
    /// start in the same moment must not share a seed and so must not share an id.
    /// </summary>
    public static string NewId() => Convert.ToHexStringLower(RandomNumberGenerator.GetBytes(Length / 2));
}
