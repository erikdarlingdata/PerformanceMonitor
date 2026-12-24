/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Notifications;

/// <summary>
/// The status words a route's row shows when its scope matches nothing (#5750), so the Lite Notification Routes
/// window and the Darling viewer's routes grid say the same thing.
/// </summary>
public static class NotificationRouteStatusText
{
    /// <summary>A server-scoped route whose server was removed. It matches nothing.</summary>
    public const string OrphanedServer = "Orphaned: server removed";

    /// <summary>A tag-scoped route whose tag was deleted. It matches nothing.</summary>
    public const string OrphanedTag = "Orphaned: tag deleted";

    /// <summary>A tag-scoped route the loader could not expand because the tag data could not be read. It matches nothing
    /// until a reload succeeds, so it is never shown as OK.</summary>
    public const string TagDataUnreadable = "Not active: tag data unreadable";

    /// <summary>The same for a server-scoped route whose server list could not be built.</summary>
    public const string ScopeDataUnreadable = "Not active: scope data unreadable";
}
