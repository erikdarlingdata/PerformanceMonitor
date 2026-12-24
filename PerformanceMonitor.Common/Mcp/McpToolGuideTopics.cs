/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using System.Linq;

namespace PerformanceMonitor.Common;

/// <summary>
/// The cross-tool reading guides <c>get_tool_guide</c> serves by name (#3898), stated once. Texts are <c>const</c> so a tool's tail
/// can include one verbatim in an attribute. Both SKUs serve the same set.
/// <para>One partial file per tool family (<c>McpToolGuideTopics.&lt;Family&gt;.cs</c>, e.g. <see cref="s_healthParser"/>).
/// <see cref="All"/> is built in a static constructor, which runs after every part's field initializers.</para>
/// </summary>
public static partial class McpToolGuideTopics
{
    /// <summary>Every topic, in the order the index lists them: every family's array, family arrays in a fixed
    /// order, each family's own topics in its own declared order.</summary>
    public static IReadOnlyList<McpToolGuideTopic> All { get; }

    static McpToolGuideTopics()
    {
        All = new[] { s_healthParser, s_data, s_sqlCore, s_sqlTail, s_alerting, s_platform, s_pgA, s_pgB }
            .SelectMany(topics => topics)
            .ToList();
    }
}
