using System;

namespace PerformanceMonitor.PlanAnalysis;

/// <summary>
/// The limits on plan XML that a person or an MCP client supplies: a file opened or dropped in a viewer, pasted text,
/// or the <c>plan_xml</c> argument of <c>analyze_plan_xml</c>. One pass over the characters, BEFORE any parse, so a
/// refused input costs milliseconds.
/// <para>Not part of <see cref="ShowPlanParser.Parse"/> or the viewer's <c>LoadPlan</c>: plans the collectors stored go
/// through both and keep their own limits (16M characters, depth 1,000).</para>
/// </summary>
public static class CallerPlanXml
{
    /// <summary>
    /// The most attributes one element may carry. Parse cost of one element grows with the SQUARE of its attribute
    /// count (27 s at 1,000,000 attributes, inside the 16M-character cap), while the same attributes spread over many
    /// elements cost almost nothing. At 1,000 the worst 16M-character input parses in about half a second, with 50x of
    /// room over the widest element in the test fixtures.
    /// </summary>
    internal const int MaxAttributesPerElement = 1_000;

    /// <summary>
    /// Returns why <paramref name="xml"/> is refused, or null when it may go on to the parser. The sentence
    /// names the limit, so it can go to the caller as it is (an MCP refusal or a viewer dialog).
    /// </summary>
    public static string? RefusalReason(string? xml)
    {
        if (string.IsNullOrEmpty(xml)) return null;

        // Showplan XML never has a DTD. Refusing one closes entity expansion (up to 10M characters from
        // a few hundred) without asking anyone to hand-craft a plan that needs it.
        if (xml.Contains("<!DOCTYPE", StringComparison.Ordinal))
            return "The plan XML has a DOCTYPE declaration. Showplan XML never has one, so it is not read.";

        // Count the '=' signs between '<' and '>' that are OUTSIDE a quoted value. A '>' or '=' inside a value is text
        // (a predicate such as [a]=[b]), and a hostile tag can hide behind a '>' in a value. '<' always starts a new tag
        // and clears the quote, since a value cannot hold '<', so a stray quote in a comment or CDATA cannot carry over.
        var inTag = false;
        var quote = '\0';
        var attributes = 0;
        foreach (var c in xml)
        {
            if (c == '<')
            {
                inTag = true;
                quote = '\0';
                attributes = 0;
            }
            else if (!inTag)
            {
                continue;
            }
            else if (quote != '\0')
            {
                if (c == quote) quote = '\0';
            }
            else if (c == '"' || c == '\'')
            {
                quote = c;
            }
            else if (c == '=')
            {
                if (++attributes > MaxAttributesPerElement)
                    return $"An element in the plan XML has more than {MaxAttributesPerElement:N0} attributes. A real showplan element has fewer than 50, and the parser slows down sharply as one element grows past that, so the plan is not read.";
            }
            else if (c == '>')
            {
                inTag = false;
            }
        }

        return null;
    }
}
