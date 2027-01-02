/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Collectors;

/// <summary>#14704: ends an Always On batch before its first read, with no result set, on a server where Always On is off.</summary>
internal static class AlwaysOnGate
{
    /// <summary>A NULL property goes on to the query. So does engine edition 8, Azure SQL Managed Instance, which has its groups
    /// whatever the property says.</summary>
    public const string ReturnWhenOff = @"
IF CONVERT(integer, SERVERPROPERTY('IsHadrEnabled')) = 0
AND CONVERT(integer, SERVERPROPERTY('EngineEdition')) <> 8
BEGIN
    RETURN;
END;
";
}
