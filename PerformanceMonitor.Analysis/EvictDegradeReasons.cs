/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Analysis;

/// <summary>Why a plan eviction is refused on one server. The strings are a consumer API: add new ones freely, never
/// redefine an existing one.</summary>
public static class EvictDegradeReasons
{
    /// <summary><c>DBCC FREEPROCCACHE</c> is not a statement this engine edition has (Azure SQL Database).
    /// Not a permission problem and no grant fixes it.</summary>
    public const string UnsupportedOnPlatform = "evict_unsupported_on_platform";

    /// <summary>The remediation credential lacks <c>ALTER SERVER STATE</c>. A grant fixes this one, which is
    /// why it is not the same reason as <see cref="UnsupportedOnPlatform"/>.</summary>
    public const string PermissionDenied = "evict_permission_denied";
}
