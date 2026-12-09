/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

#pragma warning disable MCPEXP005 // #11112: the Skills package marks its API experimental (SEP-2640 is in public beta)

using System;
using System.Collections.Generic;
using System.Text;
using ModelContextProtocol.Extensions.Skills;
using PerformanceMonitor.Common;

namespace Microsoft.Extensions.DependencyInjection;

/// <summary>
/// #11112: the reading guides <c>get_tool_guide</c> serves, served again as one MCP skill (the
/// <c>io.modelcontextprotocol/skills</c> extension, SEP-2640) for clients that support Skills. The skill's main document
/// lists every guide with a one-line description, and each guide is its own file under <c>references/</c>, so a client
/// loads only the guide a task needs and the 24,000-character answer budget of <c>get_tool_guide</c> does not apply.
///
/// <para><b>One source.</b> A guide file's bytes are the text <c>get_tool_guide</c> returns for that tool or topic: a
/// tool's tail from <see cref="McpToolGuideCatalog"/> and a topic's <see cref="McpToolGuideTopic.Guide"/>. Nothing is
/// copied into a second store, so a guide edit reaches both. The statement filter (#8320) sweeps the files when they
/// are read (<see cref="SensitiveStatementOutputFilter.ReadResourceInstance"/>), through the same sweep that covers a
/// tool answer. Authorization is the host's: the skill rides the same HTTP route as the tools, behind the same token gate.</para>
///
/// <para><b>Order.</b> The package is built when this is called, from the tools registered so far, so a host calls
/// <see cref="WithGuideSkill"/> after its last <c>WithGeminiCompatibleTools</c>.</para>
/// </summary>
public static class McpGuideSkill
{
    /// <summary>The folder under the skill's root that holds one file per tool guide.</summary>
    internal const string ToolsFolder = "references/tools/";

    /// <summary>The folder under the skill's root that holds one file per topic guide.</summary>
    internal const string TopicsFolder = "references/topics/";

    private const int OneLineMaxChars = 110;

    /// <summary>The path of the guide file for one tool, relative to the skill's root.</summary>
    public static string ToolFilePath(string toolName) => ToolsFolder + toolName + ".md";

    /// <summary>The path of the guide file for one topic, relative to the skill's root.</summary>
    public static string TopicFilePath(string topicName) => TopicsFolder + topicName + ".md";

    /// <summary>The URI of one file of the skill named <paramref name="skillName"/>.</summary>
    public static string FileUri(string skillName, string path) => "skill://" + skillName + "/" + path;

    /// <summary>
    /// Serves the guide skill: builds it from the tools registered on <paramref name="builder"/> so far and
    /// <see cref="McpToolGuideTopics.All"/>, and registers it and its files.
    /// </summary>
    /// <param name="builder">The MCP server builder, after every tool class is registered.</param>
    /// <param name="skillName">The skill's name: lowercase letters, digits and hyphens.</param>
    /// <param name="product">The product's name as the skill text says it.</param>
    public static IMcpServerBuilder WithGuideSkill(this IMcpServerBuilder builder, string skillName, string product)
    {
        ArgumentNullException.ThrowIfNull(builder);
        var catalog = McpSchemaCompat.GuideCatalogOf(builder.Services);
        return builder.WithSkillPackages(new[] { Build(catalog, McpToolGuideTopics.All, skillName, product) });
    }

    /// <summary>
    /// The skill package for <paramref name="catalog"/> and <paramref name="topics"/>: <c>SKILL.md</c> plus one file per
    /// tool that has a guide and one per topic. A guide file holds the guide text and nothing else.
    /// </summary>
    public static McpServerSkillPackage Build(
        McpToolGuideCatalog catalog,
        IReadOnlyList<McpToolGuideTopic> topics,
        string skillName,
        string product)
    {
        ArgumentNullException.ThrowIfNull(catalog);
        ArgumentNullException.ThrowIfNull(topics);
        ArgumentException.ThrowIfNullOrWhiteSpace(skillName);
        ArgumentException.ThrowIfNullOrWhiteSpace(product);

        var files = new List<McpServerSkillFile>();
        var index = new StringBuilder();

        index.Append("---\n");
        index.Append("name: ").Append(skillName).Append('\n');
        index.Append("description: Reading guides for the ").Append(product)
            .Append(" MCP tools, what each tool's fields mean and where its answers mislead, plus guides that span several tools. ")
            .Append("Use it when a tool description says Reading guide, or when an answer is hard to read.\n");
        index.Append("---\n\n");
        index.Append("# ").Append(product).Append(" reading guides\n\n");
        index.Append("Each guide is a separate file. Read only the ones the task needs. ")
            .Append("The same text is served by the get_tool_guide tool, for clients without skills.\n\n");

        index.Append("## Guides that span tools\n\n");
        foreach (var topic in topics)
        {
            var path = TopicFilePath(topic.Name);
            files.Add(McpServerSkillFile.FromText(path, topic.Guide, "text/markdown"));
            index.Append("- [").Append(topic.Name).Append("](").Append(path).Append("): ").Append(OneLine(topic.Summary)).Append('\n');
        }

        index.Append("\n## Tool guides\n\n");
        foreach (var name in catalog.ToolsWithGuides)
        {
            if (!catalog.TryGetTool(name, out var canonical, out var tail) || tail is null)
            {
                continue;
            }

            var path = ToolFilePath(canonical);
            files.Add(McpServerSkillFile.FromText(path, tail, "text/markdown"));
            var summary = catalog.TryGetHead(canonical, out var head) ? OneLine(head) : "";
            index.Append("- [").Append(canonical).Append("](").Append(path).Append(')');
            if (summary.Length > 0)
            {
                index.Append(": ").Append(summary);
            }

            index.Append('\n');
        }

        files.Insert(0, McpServerSkillFile.FromText("SKILL.md", index.ToString(), "text/markdown"));
        return McpServerSkillPackage.Create(files, new McpServerSkillPackageCreateOptions());
    }

    /// <summary>The first sentence of <paramref name="text"/>, on one line and cut at a word boundary under
    /// <see cref="OneLineMaxChars"/> characters.</summary>
    internal static string OneLine(string text)
    {
        var flat = string.Join(' ', text.Split((char[]?)null, StringSplitOptions.RemoveEmptyEntries));
        var stop = flat.IndexOf(". ", StringComparison.Ordinal);
        if (stop >= 0)
        {
            flat = flat[..(stop + 1)];
        }

        if (flat.Length <= OneLineMaxChars)
        {
            return flat;
        }

        var cut = flat.LastIndexOf(' ', OneLineMaxChars);
        return flat[..(cut > 0 ? cut : OneLineMaxChars)].TrimEnd(',', ';', ':') + "...";
    }
}
