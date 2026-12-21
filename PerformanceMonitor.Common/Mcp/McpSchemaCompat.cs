/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Diagnostics.CodeAnalysis;
using System.Reflection;
using System.Text.Json;
using System.Text.Json.Nodes;
using Microsoft.Extensions.AI;
using ModelContextProtocol.Server;
using PerformanceMonitor.Common;

namespace Microsoft.Extensions.DependencyInjection;

/// <summary>
/// MCP tool registration that produces JSON schemas tolerated by stricter function-calling validators (Gemini, Antigravity).
/// The stock <c>WithTools&lt;T&gt;()</c> emits <c>{ "type": ["string", "null"], "default": null }</c> for a nullable-with-default
/// parameter. Gemini rejects union <c>type</c> arrays and <c>default</c> and drops the whole tool set (#1074).
/// This registers tools like the SDK's <c>WithTools&lt;T&gt;()</c> with a schema transform that collapses nullable unions and strips
/// <c>default</c>. Optionality stays conveyed by <c>required</c>, and the .NET default still applies at invocation.
/// It is also where the two-tier description split happens (#3898): a description carrying <see cref="McpToolGuide.Marker"/> is
/// served as its head, and its tail is recorded in the <see cref="McpToolGuideCatalog"/> that <c>get_tool_guide</c> reads.
/// </summary>
public static class McpSchemaCompat
{
    /// <summary>
    /// Shared schema-creation options applied to every Gemini-compatible tool. Immutable, so a single
    /// instance is reused across all registrations.
    /// </summary>
    private static readonly AIJsonSchemaCreateOptions GeminiCompatSchemaOptions = new()
    {
        TransformOptions = new AIJsonSchemaTransformOptions
        {
            TransformSchemaNode = CollapseGeminiUnsupportedKeywords
        },
        IncludeParameter = parameter => !IsRequestScoped(parameter.ParameterType)
    };

    /// <summary>
    /// #9388: the SDK's request-scoped parameter types, bound from the request and never served in a schema (<c>find_tools</c> takes
    /// the request's <c>McpServer</c>). The SDK excludes them through the table <see cref="SchemaOptionsFor"/> describes, and this
    /// type check keeps them out when that lookup misses.
    /// </summary>
    private static bool IsRequestScoped(Type type) => type == typeof(McpServer);

    /// <summary>
    /// The four MCP entry-point tools (#3898): list servers, size up the fleet, analyze one server, and read the guides
    /// <c>tools/list</c> leaves out. Each is served with <c>_meta["anthropic/alwaysLoad"] = true</c>, which keeps it loaded when tool
    /// search defers the rest. Lite has no <c>get_fleet_overview</c>, so that name never matches there.
    /// </summary>
    private static readonly HashSet<string> AlwaysLoadedToolNames = new(StringComparer.Ordinal)
    {
        "list_servers",
        "get_fleet_overview",
        "analyze_server",
        "get_tool_guide"
    };

    /// <summary>
    /// #4075: a per-provider copy of <see cref="GeminiCompatSchemaOptions"/> whose <c>IncludeParameter</c> excludes DI-service
    /// parameters by type. The SDK records DI parameters keyed by <see cref="ParameterInfo"/> reference identity from one
    /// <c>GetParameters()</c> call, then looks them up after a second call in <c>CreateFunctionJsonSchema</c>.
    /// <c>RuntimeMethodInfo</c> fills its parameter cache non-atomically, so a concurrent first call can return two different arrays,
    /// the lookup misses, and the DI service leaks into the served schema. This check is ANDed with the SDK's and ignores identity.
    /// Binding at invocation is unaffected. The SDK's request-scoped types take the same path, so <see cref="IsRequestScoped"/>
    /// excludes the one a tool takes (#9388: <c>McpServer</c>) by type too.
    /// </summary>
    internal static AIJsonSchemaCreateOptions SchemaOptionsFor(IServiceProvider services)
    {
        var isService = services.GetService<IServiceProviderIsService>();
        if (isService is null)
        {
            return GeminiCompatSchemaOptions;
        }

        var baseInclude = GeminiCompatSchemaOptions.IncludeParameter;
        return GeminiCompatSchemaOptions with
        {
            IncludeParameter = parameter =>
                !isService.IsService(parameter.ParameterType) && (baseInclude is null || baseInclude(parameter))
        };
    }

    /// <summary>
    /// Adds the <see cref="McpServerToolAttribute"/>-marked static methods on <typeparamref name="TToolType"/> as MCP tools with
    /// Gemini-compatible schemas. Replaces the SDK's <c>WithTools&lt;TToolType&gt;()</c> for tool classes whose methods are all static.
    /// </summary>
    public static IMcpServerBuilder WithGeminiCompatibleTools<[DynamicallyAccessedMembers(
        DynamicallyAccessedMemberTypes.PublicMethods |
        DynamicallyAccessedMemberTypes.NonPublicMethods)] TToolType>(
        this IMcpServerBuilder builder) =>
        builder.WithGeminiCompatibleToolsOf(typeof(TToolType));

    /// <summary>
    /// <see cref="WithGeminiCompatibleTools{TToolType}(IMcpServerBuilder)"/> for a tool class named by its <see cref="Type"/>, for a host
    /// that finds its tool classes by <see cref="McpServerToolTypeAttribute"/>. The name differs from the generic method's so a lookup
    /// of that method by name finds exactly one.
    /// </summary>
    public static IMcpServerBuilder WithGeminiCompatibleToolsOf(
        this IMcpServerBuilder builder,
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicMethods | DynamicallyAccessedMemberTypes.NonPublicMethods)] Type toolType)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(toolType);

        var catalog = GuideCatalogOf(builder.Services);
        var parameterTypes = ParameterTypesOf(builder.Services);

        foreach (var toolMethod in toolType.GetMethods(
            BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Static | BindingFlags.Instance))
        {
            if (toolMethod.GetCustomAttribute<McpServerToolAttribute>() is not { } toolAttribute)
            {
                continue;
            }

            /* All Performance Monitor tools are static methods that receive their dependencies as
               parameters resolved from DI. Instance tools would need a target factory (as the SDK's
               WithTools does); fail loudly rather than silently skip if that ever changes. */
            if (!toolMethod.IsStatic)
            {
                throw new InvalidOperationException(
                    $"{toolType.FullName}.{toolMethod.Name} is an instance method; " +
                    $"{nameof(WithGeminiCompatibleTools)} only supports static tool methods.");
            }

            /* #3898 D1/D3: the ONE place the two-tier split happens, for every tool on every SKU. tools/list
               serves the head (plus the guide pointer) of a description carrying McpToolGuide.Marker, and the
               whole description of one that does not. The tail goes to the catalog get_tool_guide reads.
               Split throws on a malformed marker, so a bad conversion fails at registration, not on the wire. */
            var toolName = toolAttribute.Name ?? toolMethod.Name;
            var description = toolMethod.GetCustomAttribute<DescriptionAttribute>()?.Description;
            var served = description is null ? null : McpToolGuide.Served(description);
            catalog.Register(toolName, description);

            /* #3898 D10: the four entry tools carry _meta["anthropic/alwaysLoad"] = true so Claude Code
               keeps them loaded when it defers the rest. JsonObject seeds McpServerToolCreateOptions.Meta,
               which the SDK copies onto the served Tool.Meta (ModelContextProtocol.Core 2.2.0). The factory
               below builds a fresh JsonObject per created tool: a JsonNode is mutable and belongs to one
               parent, so one instance must not be shared by every service provider that builds the tool. */
            var alwaysLoad = AlwaysLoadedToolNames.Contains(toolName);

            /* Mirror the SDK's static-method registration (McpServerBuilderExtensions.WithTools<T>):
               Services = the DI provider so service-typed parameters are excluded from the schema and
               resolved per-request. The additions are SchemaCreateOptions, the served Description, and Meta. */
            builder.Services.AddSingleton((Func<IServiceProvider, McpServerTool>)(services =>
            {
                var tool = McpServerTool.Create(
                    toolMethod,
                    target: null,
                    options: new McpServerToolCreateOptions
                    {
                        Services = services,
                        SchemaCreateOptions = SchemaOptionsFor(services),
                        Description = served,
                        Meta = alwaysLoad ? new JsonObject { ["anthropic/alwaysLoad"] = true } : null
                    });

                /* #9065: a tool whose database_name the host's filter resolves says so in that parameter's served
                   description. The one predicate (McpDatabaseNameResolver.Resolves) decides both, for every tool on both SKUs. */
                McpDatabaseNameResolver.DescribeMatching(tool.ProtocolTool);

                /* The CLR type and nullability of each parameter the caller supplies, for the call-tool guard
                   (McpUnknownArgumentGuard), which refuses a value the SDK's binder cannot read into that type. The
                   served schema cannot say it: "integer" covers int, long, short and byte alike, and nullability is
                   absent. Which parameters a caller supplies is read back from the schema the created tool serves, so
                   the record holds exactly what that schema lists: the DI services it leaves out, and a
                   CancellationToken the SDK binds from the request, are left out here too, and neither rule is
                   repeated. */
                var advertised = AdvertisedParameterNames(tool);
                parameterTypes.Register(toolName, toolMethod, parameter => parameter.Name is { } name && advertised.Contains(name));

                return tool;
            }));
        }

        return builder;
    }

    /// <summary>
    /// The one <see cref="McpToolGuideCatalog"/> per service collection, found or added as a singleton. It is a service, so
    /// <c>get_tool_guide</c> receives it by injection and it never appears in that tool's schema.
    /// </summary>
    internal static McpToolGuideCatalog GuideCatalogOf(IServiceCollection services)
    {
        foreach (var descriptor in services)
        {
            if (descriptor.ServiceType == typeof(McpToolGuideCatalog)
                && !descriptor.IsKeyedService
                && descriptor.ImplementationInstance is McpToolGuideCatalog existing)
            {
                return existing;
            }
        }

        var catalog = new McpToolGuideCatalog();
        services.AddSingleton(catalog);
        return catalog;
    }

    /// <summary>
    /// The parameter names the created tool's served schema lists, matched exactly, as the SDK's binder matches them.
    /// Empty for a schema that is not an object, or lists no properties: a tool that takes nothing a caller may send.
    /// </summary>
    private static HashSet<string> AdvertisedParameterNames(McpServerTool tool)
    {
        var names = new HashSet<string>(StringComparer.Ordinal);
        var schema = tool.ProtocolTool.InputSchema;

        if (schema.ValueKind == JsonValueKind.Object
            && schema.TryGetProperty("properties", out var properties)
            && properties.ValueKind == JsonValueKind.Object)
        {
            foreach (var property in properties.EnumerateObject())
            {
                names.Add(property.Name);
            }
        }

        return names;
    }

    /// <summary>
    /// The one <see cref="McpToolParameterTypes"/> per service collection, found-or-added the way
    /// <see cref="GuideCatalogOf"/> is. The call-tool guard reads it from the request's services.
    /// </summary>
    private static McpToolParameterTypes ParameterTypesOf(IServiceCollection services)
    {
        foreach (var descriptor in services)
        {
            if (descriptor.ServiceType == typeof(McpToolParameterTypes)
                && !descriptor.IsKeyedService
                && descriptor.ImplementationInstance is McpToolParameterTypes existing)
            {
                return existing;
            }
        }

        var types = new McpToolParameterTypes();
        services.AddSingleton(types);
        return types;
    }

    /// <summary>
    /// Rewrites one generated schema node into the subset Gemini's validator accepts: nullable <c>type</c> unions collapse to the
    /// non-null type and <c>default</c> is removed. Non-object nodes are returned unchanged.
    /// </summary>
    private static JsonNode CollapseGeminiUnsupportedKeywords(AIJsonSchemaTransformContext context, JsonNode node)
    {
        if (node is JsonObject obj)
        {
            /* Collapse "type": ["string","null"] -> "type": "string". */
            if (obj["type"] is JsonArray typeArray)
            {
                string? singleType = null;
                foreach (var element in typeArray)
                {
                    var typeName = element?.GetValue<string>();
                    if (typeName is not null && typeName != "null")
                    {
                        singleType = typeName;
                        break;
                    }
                }

                if (singleType is not null)
                {
                    obj["type"] = singleType;
                }
            }

            /* Strip the "default" keyword; Gemini rejects it. The .NET method default still applies
               when the argument is omitted, and the description documents it. */
            obj.Remove("default");
        }

        return node;
    }
}
