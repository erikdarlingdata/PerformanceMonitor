/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;

namespace PerformanceMonitor.Common;

/// <summary>
/// The single source of truth for how a SQL Server error number is judged. <see cref="IsMasterAccessDenied"/> and
/// <see cref="ShouldFallBackToSingleDatabase"/> are different questions (#1631). The retryable set is disjoint from both (#1506).
/// Plain integers with no SqlClient dependency, so every project can reference it.
/// </summary>
public static class SqlErrorClassification
{
    /// <summary>
    /// Errors that are temporary by nature: the operation may well succeed if tried again.
    /// </summary>
    public static readonly IReadOnlySet<int> TransientErrorNumbers = new HashSet<int>
    {
        -2,     // Timeout
        -1,     // General network error
        2,      // Timeout (alternative)
        53,     // Named pipe / network not found
        233,    // Connection closed
        10053,  // Transport-level error (connection was forcibly closed)
        10054,  // Connection reset by peer
        10060,  // Connection timed out
        10061,  // Connection refused
        40143,  // Azure SQL transient
        40197,  // Azure SQL transient - service encountered an error
        40501,  // Azure SQL - service is currently busy
        40613,  // Azure SQL - database not currently available
        49918,  // Azure SQL - not enough resources to process request
        49919,  // Azure SQL - cannot process create/update request
        49920   // Azure SQL - cannot process request (too many operations)
    };

    /// <summary>
    /// Errors meaning a login cannot read <c>master</c>, so Azure SQL DB collectors fall back to their own catalog (#857).
    /// Entries describe the login's rights, never reachability: 40613 and 40615 do not belong (#1506). 4060 and 18456 stay because
    /// a contained user gets them on master, but they can also be transient, so callers treat the verdict as revocable.
    /// </summary>
    public static readonly IReadOnlySet<int> MasterAccessDeniedErrorNumbers = new HashSet<int>
    {
        229,   // Permission denied on object
        230,   // Permission denied on column
        916,   // Server principal cannot access the database under the current security context
        4060,  // Cannot open database requested by the login
        18456  // Login failed for user
    };

    /// <summary>
    /// Errors after which Azure SQL DB database-scoped collection stops enumerating from <c>master</c> and uses its own catalog:
    /// <see cref="MasterAccessDeniedErrorNumbers"/> plus 40615, a server firewall rejection that a database-level IP rule can
    /// still allow (#1631). The verdict is revocable: it expires, clears when a server returns from an outage, and is skipped with
    /// no target database. 40613 stays out because it is transient.
    /// </summary>
    public static readonly IReadOnlySet<int> SingleDatabaseFallbackErrorNumbers = new HashSet<int>(
        MasterAccessDeniedErrorNumbers)
    {
        40615  // Azure SQL - client IP not allowed at the logical server (database-level rule may still allow)
    };

    /// <summary>
    /// True when the error is temporary and the operation is worth retrying.
    /// </summary>
    public static bool IsTransient(int errorNumber) => TransientErrorNumbers.Contains(errorNumber);

    /// <summary>
    /// True when the error means this login cannot read <c>master</c>. Never true for an error that
    /// only means the server was unreachable, see <see cref="MasterAccessDeniedErrorNumbers"/>.
    /// </summary>
    public static bool IsMasterAccessDenied(int errorNumber) => MasterAccessDeniedErrorNumbers.Contains(errorNumber);

    /// <summary>
    /// True when database-scoped collection should fall back to the connection's own catalog instead of
    /// enumerating from <c>master</c>. Broader than <see cref="IsMasterAccessDenied"/>, see
    /// <see cref="SingleDatabaseFallbackErrorNumbers"/>.
    /// </summary>
    public static bool ShouldFallBackToSingleDatabase(int errorNumber) =>
        SingleDatabaseFallbackErrorNumbers.Contains(errorNumber);

    /// <summary>
    /// True when the error means the connection to a database could not be made or kept, as opposed to a query that
    /// ran and failed (#6312): firewall, database unavailable, login or open failure, dropped connection, timeout.
    /// Built from the two sets above.
    /// A per-database fan-out uses it to report the server-unreachable failure ahead of a missing XE session.
    /// </summary>
    public static bool IsConnectionFailure(int errorNumber) =>
        TransientErrorNumbers.Contains(errorNumber) || SingleDatabaseFallbackErrorNumbers.Contains(errorNumber);

    /// <summary>
    /// True when the network connection itself could not be made or was dropped (#14214). A timeout (-2) and the errors Azure SQL
    /// answers with are not in it: there the server was reached.
    /// </summary>
    public static bool IsConnectionLost(int errorNumber) =>
        errorNumber is -1 or 2 or 53 or 233 or 10053 or 10054 or 10060 or 10061;
}
