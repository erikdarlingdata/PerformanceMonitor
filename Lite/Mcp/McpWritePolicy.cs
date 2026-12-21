using Microsoft.Extensions.DependencyInjection;
using ModelContextProtocol.Protocol;
using ModelContextProtocol.Server;
using PerformanceMonitor.Common;

namespace PerformanceMonitorLite.Mcp;

/// <summary>
/// The switch in front of every MCP tool that changes what Lite stores. Once MCP is on, every registered tool is callable by any client
/// let in, so a client that approves calls automatically could mute analysis findings without the operator being asked. The write tools
/// sit behind <see cref="WritesSetting"/> (<see cref="McpSettings.AllowWrites"/>), default OFF, the twin of Darling's <c>mcp.allowWrites</c>
/// (<c>DarlingMcpWritePolicy</c>).
///
/// <para>A write that is not allowed is absent from the served tool collection, not hidden from <c>tools/list</c>: the SDK's
/// <c>tools/call</c> dispatch uses the same collection, so a call fails as an unknown tool. The instructions name the setting so a refused
/// agent knows what to ask for.</para>
///
/// <para>Every tool carries annotation hints (<see cref="ApplyAnnotations"/>): reads <c>readOnlyHint</c>, writes <c>destructiveHint</c>.
/// Under the MCP spec a tool with no hint counts as destructive, and the hints protect nothing by themselves, so they come with the
/// setting and not instead of it.</para>
///
/// <para>Lite's endpoint is loopback-only behind the shared Host-header guard and needs the MCP token unless mcp_allow_tokenless_loopback is
/// on. The write tools need <see cref="WritesSetting"/> and a usable token (<see cref="McpTokenStore.IsUsableToken"/>). With
/// mcp_allow_tokenless_loopback on, only the read tools are served (<see cref="McpHostService.DecideServing"/>, which Darling's
/// <c>DarlingMcpWritePolicy.ResolveForStart</c> mirrors). <c>settings.sample.json</c> and the README's MCP section say so. The setting
/// has no UI control, so no tooltip.</para>
/// </summary>
internal static class McpWritePolicy
{
    /// <summary>The settings.json key that serves the write tools.</summary>
    internal const string WritesSetting = "mcp_allow_writes";

    /// <summary>The settings.json key that additionally serves <see cref="ServerAdminTools"/> (#9640), the twin of Darling's
    /// <c>mcp.allowServerAdmin</c>.</summary>
    internal const string ServerAdminSetting = "mcp_allow_server_admin";

    /// <summary>
    /// The tools that change which servers Lite connects to, or where (#9640). They save a login Lite presents to whatever host the caller
    /// names, so they need <see cref="ServerAdminSetting"/> and <see cref="WritesSetting"/> on and a usable token, as Darling's
    /// <c>DarlingMcpWritePolicy.ServerAdminTools</c>. Each is also in <see cref="WriteTools"/>. This set only adds the second switch.
    /// </summary>
    internal static readonly IReadOnlySet<string> ServerAdminTools = new HashSet<string>(StringComparer.Ordinal)
    {
        "add_servers",
        "remove_server",
        "edit_server",
    };

    /// <summary>The server admin tools by name, in ordinal order and joined with "/", for the instructions and the start logs, built from
    /// <see cref="ServerAdminTools"/> so a tool added to the set is named without an edit to the text.</summary>
    internal static string ServerAdminToolList => string.Join("/", ServerAdminTools.Order(StringComparer.Ordinal));

    /// <summary>
    /// Every registered tool that writes to what Lite stores: the analysis mute and its undo, and the notification-route disable and delete.
    /// <c>analyze_server</c> persists the findings it derives but changes no operator setting, so it is a read, as on Darling.
    /// <c>McpWritePolicyTests</c> fails unless every registered tool is in this set or on its read-only list.
    /// </summary>
    internal static readonly IReadOnlySet<string> WriteTools = new HashSet<string>(StringComparer.Ordinal)
    {
        "mute_analysis_finding",
        "unmute_analysis_finding",

        /* #5750: the notification-route disable and delete. Classified here, the one place a write is declared, so the existing
           switch serves them only when mcp_allow_writes is true. get_notification_routes is a read. */
        "set_notification_route_enabled",
        "delete_notification_route",

        /* #9639: authoring a route, the twins of Darling's create_notification_route and update_notification_route. */
        "create_notification_route",
        "update_notification_route",

        /* #9639: the mute-rule writes, Darling's twins. get_mute_rules is a read. */
        "create_mute_rule",
        "update_mute_rule",
        "delete_mute_rule",
        "set_mute_rule_enabled",

        /* #5991: the query-tag and query-tag-rule writes, Darling's twins. The three reads (list_query_tags,
           list_query_tag_rules, test_query_tag_rule) are ordinary reads. */
        /* #9640: set_server_excluded_databases is a plain write, as on Darling. */
        "set_server_excluded_databases",

        "create_query_tag",
        "update_query_tag",
        "delete_query_tag",
        "assign_query_tag",
        "unassign_query_tag",
        "create_query_tag_rule",
        "update_query_tag_rule",
        "delete_query_tag_rule",

        /* #9640: add_servers, remove_server and edit_server are also in ServerAdminTools, which adds mcp_allow_server_admin as a
           second switch, the shape of Darling's DarlingMcpWritePolicy. */
        "add_servers",
        "remove_server",
        "edit_server",

        /* #9640: Darling's reset_collector_schedules twin. get_collector_schedules is a read. */
        "reset_collector_schedules",

        /* #9639: the alert-settings update, Darling's twin. get_alert_settings is a read. */
        "update_alert_settings",
    };

    /// <summary>A write, a server administration tool included (every one is also in <see cref="WriteTools"/>).</summary>
    internal static bool IsWrite(string toolName) => WriteTools.Contains(toolName);

    internal static bool IsServerAdmin(string toolName) => ServerAdminTools.Contains(toolName);

    /// <summary>True when a tool is served under the two switches: a server admin tool needs both, any other write needs
    /// <paramref name="allowWrites"/>, a read is always served.</summary>
    internal static bool IsServed(string toolName, bool allowWrites, bool allowServerAdmin) =>
        IsServerAdmin(toolName) ? allowWrites && allowServerAdmin : !IsWrite(toolName) || allowWrites;

    /// <summary>
    /// Removes every write tool from <paramref name="tools"/> in place unless <paramref name="allowWrites"/> is true (the host runs this
    /// once when the SDK's options are built), and stamps the annotation hints on the rest. Null-safe.
    /// </summary>
    internal static void Apply(McpServerPrimitiveCollection<McpServerTool>? tools, bool allowWrites, bool allowServerAdmin = false)
    {
        if (tools is null)
        {
            return;
        }

        var refused = tools.Where(tool => !IsServed(tool.ProtocolTool.Name, allowWrites, allowServerAdmin)).ToList();
        foreach (var tool in refused)
        {
            tools.Remove(tool);
        }

        ApplyAnnotations(tools);
    }

    /// <summary>A fresh collection holding only the tools that are served under <paramref name="allowWrites"/>;
    /// the input is untouched. The same shape as Darling's <c>FilterToolCollection</c>.</summary>
    internal static McpServerPrimitiveCollection<McpServerTool> FilterToolCollection(
        McpServerPrimitiveCollection<McpServerTool>? allTools, bool allowWrites, bool allowServerAdmin = false)
    {
        var served = new McpServerPrimitiveCollection<McpServerTool>();

        if (allTools is not null)
        {
            foreach (var tool in allTools)
            {
                if (IsServed(tool.ProtocolTool.Name, allowWrites, allowServerAdmin))
                {
                    served.Add(tool);
                }
            }
        }

        return served;
    }

    /// <summary>
    /// Stamps the MCP annotation hints from the tool name: every tool outside <see cref="WriteTools"/> is read-only and not destructive,
    /// every write is destructive and not read-only. A title an attribute already set is kept.
    /// </summary>
    internal static void ApplyAnnotations(IEnumerable<McpServerTool>? tools)
    {
        if (tools is null)
        {
            return;
        }

        foreach (var tool in tools)
        {
            var protocol = tool.ProtocolTool;
            var annotations = protocol.Annotations ?? new ToolAnnotations();
            var write = IsWrite(protocol.Name);
            /* #5820: claim and submit change investigation state only, so they are neither read-only nor destructive. */
            var stateOnly = !write && McpInvestigationPolicy.IsStateChanging(protocol.Name);
            annotations.ReadOnlyHint = !write && !stateOnly;
            annotations.DestructiveHint = write;
            protocol.Annotations = annotations;

            /* #9065: a tool that changes state takes database_name in its exact spelling only, and its description says so. */
            McpDatabaseNameResolver.DescribeMatching(protocol);
        }
    }

    /// <summary>
    /// The registration the host calls: once the SDK has gathered every registered tool into
    /// <c>McpServerOptions.ToolCollection</c>, drop the writes the setting does not offer and stamp the hints.
    /// <c>PostConfigure</c> runs after the SDK's own options setup, so it sees the full set, and the narrowed
    /// collection is the one every request is served from. Default (setting absent): every write tool is absent.
    /// #5789: it also sets the server instructions, from the tool names before and after the narrowing, so their
    /// census counts the set <c>tools/list</c> serves; they used to carry a fixed catalog count.
    /// </summary>
    internal static IServiceCollection AddMcpWritePolicy(this IServiceCollection services, bool allowWrites, McpHostService.McpServing? serving = null,
        bool allowServerAdmin = false) =>
        services.PostConfigure<McpServerOptions>(options =>
        {
            var catalog = ToolNames(options.ToolCollection);
            Apply(options.ToolCollection, allowWrites, allowServerAdmin);
            options.ServerInstructions = McpInstructions.Build(catalog, ToolNames(options.ToolCollection), serving);
        });

    /// <summary>The protocol names of <paramref name="tools"/>, in collection order; empty for null.</summary>
    internal static List<string> ToolNames(IEnumerable<McpServerTool>? tools)
    {
        var names = new List<string>();
        if (tools is null)
            return names;

        foreach (var tool in tools)
            names.Add(tool.ProtocolTool.Name);

        return names;
    }
}
