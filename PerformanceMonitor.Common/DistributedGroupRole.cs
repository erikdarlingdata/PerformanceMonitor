/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Common;

/// <summary>
/// #13748: a forwarder is the read-only side of a distributed Availability Group. Its own group reads PRIMARY, and that group's local row
/// among the link rows reads SECONDARY. Such a group counts as a secondary. A server that is the primary of any other group stays a primary.
/// </summary>
public static class DistributedGroupRole
{
    /// <summary>The replica role shown for a server that is a secondary only through a distributed group.</summary>
    public const string SecondaryRole = "Secondary (distributed group)";

    /// <summary>The edition advice for such a server: its own group reads PRIMARY, so the text names the global primary.</summary>
    public const string EditionDetail =
        "This is a secondary replica in a distributed Availability Group, and every replica must run the same SQL Server edition, so decide edition and licensing on the global primary. " +
        "A failover-only secondary may be covered by Software Assurance rather than separately licensed.";

    /// <summary>
    /// #13879: the test on a link run's log row <c>g</c> for a run that found no distributed group, for both stores. Such a run stores no link row, so
    /// a group's newest link row counts only until the first one after it. A failed run proves nothing and does not match. The caller bounds
    /// <c>g.server_id</c> and <c>g.collection_time</c>, and names the collector.
    /// </summary>
    public const string EmptyRunSql = "g.status = 'SUCCESS' AND g.rows_collected = 0";

    /// <summary>
    /// The CTEs that give one server's role at each group snapshot (<c>ag_role_rows</c>) and at each link snapshot (<c>dag_role_rows</c>), for
    /// both stores. The caller defines <c>ag_local</c> and <c>dag_local</c> (collection_time, ag, role_desc) first: this server's own rows, PRIMARY
    /// or SECONDARY, the group's name in lower case, the link rows from an hour before the window on. It also defines <c>dag_empty</c>
    /// (collection_time): the link runs of the same time that match <see cref="EmptyRunSql"/>.
    /// </summary>
    /// <remarks>A snapshot takes the newest link row before it, else the first one after it, each within an hour. With none its role stands.
    /// A group can be in two distributed groups: it is read-only when it is the secondary in one, and MAX is SECONDARY then.
    /// Link snapshots more than an hour after the last group snapshot give the role themselves (#13879).
    /// An empty run next to a link snapshot counts as a PRIMARY link row of each group linked before it, but only as the link row that a group
    /// snapshot takes (#14354). It gives no role by itself, because the server can be a secondary in its own group or have left it.</remarks>
    public const string RoleRowsCtes = @"
dag_runs AS (
    SELECT
        collection_time,
        has_link,
        LAG(has_link) OVER (ORDER BY collection_time) AS link_in_previous,
        LEAD(has_link) OVER (ORDER BY collection_time) AS link_in_next
    FROM (
        SELECT DISTINCT collection_time, 1 AS has_link FROM dag_local
        UNION ALL
        SELECT collection_time, 0 FROM dag_empty
    ) AS r
),
dag_link_roles AS (
    SELECT collection_time, ag, MAX(role_desc) AS role_desc
    FROM dag_local
    GROUP BY collection_time, ag
),
dag_roles AS (
    SELECT collection_time, ag, role_desc
    FROM dag_link_roles
    UNION ALL
    SELECT e.collection_time, k.ag, 'PRIMARY'
    FROM dag_runs AS e
    JOIN (
        SELECT ag, MIN(collection_time) AS first_seen
        FROM dag_local
        GROUP BY ag
    ) AS k
      ON k.first_seen < e.collection_time
    WHERE e.has_link = 0
    AND   (e.link_in_previous = 1 OR e.link_in_next = 1)
),
role_events AS (
    SELECT a.collection_time, a.ag, CAST(NULL AS text) AS link_role
    FROM ag_local AS a
    WHERE a.role_desc = 'PRIMARY'
    AND   a.ag IN (SELECT ag FROM dag_roles WHERE role_desc = 'SECONDARY')
    UNION ALL
    SELECT collection_time, ag, role_desc
    FROM dag_roles
    WHERE ag IN (SELECT ag FROM dag_roles WHERE role_desc = 'SECONDARY')
),
role_event_links AS (
    SELECT
        collection_time,
        ag,
        link_role,
        COUNT(link_role) OVER (PARTITION BY ag ORDER BY collection_time, CASE WHEN link_role IS NULL THEN 1 ELSE 0 END ROWS UNBOUNDED PRECEDING) AS link_before,
        COUNT(link_role) OVER (PARTITION BY ag ORDER BY collection_time DESC, CASE WHEN link_role IS NULL THEN 1 ELSE 0 END ROWS UNBOUNDED PRECEDING) AS link_after
    FROM role_events
),
role_event_near AS (
    SELECT
        collection_time,
        ag,
        link_role,
        MAX(link_role) OVER (PARTITION BY ag, link_before) AS role_before,
        MAX(CASE WHEN link_role IS NOT NULL THEN collection_time END) OVER (PARTITION BY ag, link_before) AS time_before,
        MAX(link_role) OVER (PARTITION BY ag, link_after) AS role_after,
        MAX(CASE WHEN link_role IS NOT NULL THEN collection_time END) OVER (PARTITION BY ag, link_after) AS time_after
    FROM role_event_links
),
forwarder_rows AS (
    SELECT DISTINCT collection_time, ag
    FROM role_event_near
    WHERE link_role IS NULL
    AND   CASE
              WHEN time_before >= collection_time - INTERVAL '1 hour' THEN role_before
              WHEN time_after <= collection_time + INTERVAL '1 hour' THEN role_after
          END = 'SECONDARY'
),
dag_role_rows AS (
    SELECT collection_time, MIN(role_desc) AS role
    FROM dag_link_roles
    GROUP BY collection_time
),
ag_role_rows AS (
    SELECT a.collection_time, MIN(CASE WHEN f.ag IS NULL THEN a.role_desc ELSE 'SECONDARY' END) AS role
    FROM ag_local AS a
    LEFT JOIN forwarder_rows AS f
      ON  f.collection_time = a.collection_time
      AND f.ag = a.ag
    GROUP BY a.collection_time
    UNION ALL
    SELECT l.collection_time, l.role
    FROM dag_role_rows AS l
    WHERE l.collection_time > (SELECT MAX(collection_time) FROM ag_local) + INTERVAL '1 hour'
)";
}
