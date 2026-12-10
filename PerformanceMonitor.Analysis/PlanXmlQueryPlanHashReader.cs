/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// Reads the <c>QueryPlanHash</c> attribute of every statement element of a stored plan's XML (#10260). It lives apart from the
/// fact collectors because it is a parse of a string: it makes no store call and holds no pass token, so no abandonment of the pass
/// reaches it, and its one catch takes only the XML fault of an unreadable plan. The fact collectors' catches all classify an
/// abandonment and report what they swallow, which is the shape of a catch around a store read. Both products' plan input checks
/// read a fetched plan's own hash through it (<see cref="PlanInputComparison.IsComparedPlan"/>).
/// </summary>
public static class PlanXmlQueryPlanHashReader
{
    /// <summary>The hashes in document order; none when the plan is missing, withheld or unreadable. Any exception other than the XML fault propagates.</summary>
    public static IReadOnlyList<string> Read(string? planXml)
    {
        var found = new List<string>();
        if (string.IsNullOrWhiteSpace(planXml) || WithheldStatementMarker.IsMarker(planXml))
            return found;

        var settings = new System.Xml.XmlReaderSettings
        {
            DtdProcessing = System.Xml.DtdProcessing.Prohibit,
            XmlResolver = null,
            IgnoreWhitespace = true,
            IgnoreComments = true,
            ConformanceLevel = System.Xml.ConformanceLevel.Document,
        };

        try
        {
            using var reader = System.Xml.XmlReader.Create(new System.IO.StringReader(planXml), settings);
            while (reader.Read())
            {
                if (reader.NodeType == System.Xml.XmlNodeType.Element && reader.GetAttribute("QueryPlanHash") is { Length: > 0 } hash)
                    found.Add(hash);
            }
        }
        catch (System.Xml.XmlException)
        {
            return new List<string>();
        }

        return found;
    }
}
