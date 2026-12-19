/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Collectors;

/// <summary>
/// A target's server-wide <c>log_error_verbosity</c> (#12075), as <see cref="PgLogFormatCapability"/> reads it. It decides
/// whether the stderr readers take a SQLSTATE front (<c>00000: </c>) off a message: <see cref="Verbose"/> writes one on every
/// primary line, <see cref="Default"/> and <see cref="Terse"/> write none.
/// </summary>
public enum PgLogErrorVerbosity
{
    /// <summary>Not read, the read failed, the value is none of the three, or the value is not the server-wide one.</summary>
    Unknown = 0,

    /// <summary><c>terse</c>.</summary>
    Terse,

    /// <summary><c>default</c>.</summary>
    Default,

    /// <summary><c>verbose</c>.</summary>
    Verbose,
}
