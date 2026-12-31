/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Common;

/// <summary>
/// The documentation site's pages that messages name. An install package holds no docs folder, so a message gives the page's address,
/// never a repository path (#14319).
/// </summary>
public static class DocsSite
{
    private const string Root = "https://docs.erikdarling.com/";

    public const string DarlingAdmin = Root + "darling/admin/";
    public const string DarlingInstall = Root + "darling/install/";
    public const string DarlingLinux = Root + "darling/linux/";
    public const string DarlingSecurity = Root + "darling/security/";
    public const string LiteExtendedEvents = Root + "lite-extended-events/";
    public const string McpServer = Root + "mcp-server/";
}
