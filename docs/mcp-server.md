# MCP Server (LLM Integration)

Audience: operators.

Part of the [Performance Monitor documentation](../README.md#documentation).

Every edition includes an embedded [Model Context Protocol](https://modelcontextprotocol.io) server that exposes monitoring data to LLM clients like Claude Code, Cursor and [GitHub Copilot in VS Code](#github-copilot-in-vs-code).

The tools answer from the monitor's own collected store, and that is the boundary worth stating up front: **no MCP tool runs SQL an AI client wrote against your monitored servers.** The write-capable tools (Darling's view authoring, alert tuning, collector control and server onboarding) change the monitor's own configuration. Five tools reach a monitored server live, each with the product's own fixed queries. They run under the same least-privilege monitoring login the collectors use: the analysis plan fetch, the onboarding connection probe (`add_servers`), the connection test `edit_server` runs before it saves a changed connection, `test_connection` and `run_collectors_now`, which runs that server's collectors once, now. All but the plan fetch are write tools. They are served with `mcp.allowWrites` and a token, or to a named `operator` token whatever `mcp.allowWrites` says. `add_servers` and `edit_server` also need `mcp.allowServerAdmin`, and an `operator` token gets them only when both switches are on.

Only seven Darling tools act on a monitored server: `force_query_store_plan`, `unforce_query_store_plan`, `evict_cached_plan`, `recompile_module`, `create_plan_guide`, `drop_plan_guide` and `kill_session`. They run fixed statements under a separate remediation login. Each runs only when four conditions hold. The service's agent switch is on. The request is Level 3. A person turned on that server's switch for that action. The server has a remediation login given as an `env:` or `file:` reference. All server switches start off, and [Agent dispatch](darling-agent-dispatch.md) explains the four conditions. On an alert route that needs approval, a call with `dry_run` false stores a proposal, answers `proposed` and changes nothing until a person approves it. See [Action approval](darling/security.md#action-approval).

### Setup

Lite and Darling set up MCP in different ways. Follow the part for your edition, then ask a question.

#### Lite

1. Enable the MCP server in Settings (checkbox + port, default `5151`)
   - The port must be between **1024** and **65535**. Ports 0–1023 are well-known privileged ports reserved by the operating system.
   - On save, the app checks whether the chosen port is already in use and warns you if there is a conflict.
   - On startup, the app verifies the port is available before starting the MCP server.
2. Register with Claude Code. Lite's MCP server uses a token once it is turned on, like Darling's. Lite makes the token the first time the server starts. It keeps the token in Windows Credential Manager for your Windows user, under the name `PerformanceMonitorLite.Mcp_McpToken`, and never in a Lite file. Your MCP client keeps its own copy of it in its config (Claude Code's `claude mcp add --scope user` writes it to `.claude.json` in your user profile). Open Settings, Access, and press **Copy MCP config**. That copies the command below with your token in it. **Copy Token** copies the token alone. Both keep the text out of Windows Clipboard History and the cloud clipboard. **New token** makes a new token and the old one stops working at once; run **Copy MCP config** again and register it with your client.

```
claude mcp add --transport http --scope user sql-monitor http://localhost:5151/ --header "Authorization: Bearer <token>"
```

   The command puts the token on the command line. It stays in your shell history, and it shows in the process list while the command runs. PowerShell keeps its history in a file, at the path `(Get-PSReadLineOption).HistorySavePath`, so delete the line there if you ran it. To keep the token off the command line, use a `.mcp.json` file. Claude Code's documentation says a `headers` value there can hold `${NAME}`, which it replaces with the environment variable `NAME`, for example `"Authorization": "Bearer ${SQL_MONITOR_TOKEN}"`. Set that variable in the Windows environment variable settings, not with a typed command.

   If you type the command yourself, replace `<token>` with the token. A request with no token, or a wrong one, is answered `401`.

   If MCP was already on when you updated, Lite makes the token at its first start and logs a line saying so. Copy the new config then, because the old registration has no token.

   To serve local clients with no token, as earlier builds did, set `mcp_allow_tokenless_loopback` to `true` in `settings.json` and restart Lite. Lite then does not read its stored token at all: there is no gate, and Lite serves the read tools only, the two investigation reads included. The write tools and the two investigation tools that claim and report need a token (at least 16 characters, with at least 6 different ones) the gate compares against, so they stay off even with a token stored, and Lite logs one Critical line for each group you asked for. (Darling's `mcp.allowTokenlessLoopback` differs: it applies only when no token is configured.) Import Settings never brings `mcp_allow_tokenless_loopback`, `mcp_allow_writes` or `mcp_allow_investigations` in from another folder.

#### Darling

Install the service first. See [Install Darling](darling/install.md).

The MCP token gates the entire read surface. It also gates `analyze_server`, which opens live outbound connections to your monitored SQL Servers. It gates the write tools too. Those change the configuration of the monitor itself (custom views, alert tuning, adding and removing monitored servers). That is a bigger blast radius than the web dashboard has. For this reason the two are separate surfaces with separate flags, ports and tokens.

1. Turn MCP on. It is off by default, and its port is `5152`. Use one of these:
   - In the Viewer, open Settings and turn on MCP.
   - On Windows with the bundled (managed) store, run `PerformanceMonitor.Darling.Service.exe --enable-mcp`. The running service applies it within one collection sweep, with no restart. With your own PostgreSQL, or on Linux and in the compose container, run `UPDATE config.config_service SET mcp_enabled = true WHERE id = 1;` against the store's PostgreSQL instead. The service picks it up within one sweep.
   - Set `mcp.enabled` to `true` in `darling.json`. The service reads this value only to seed the store at its first start. After that, the Viewer or `--enable-mcp` and `--disable-mcp` decide.
2. Set a token. A Darling MCP server that is on but has no token does not start. The service log names the settings to add. Make a token of at least 16 characters with at least 6 different ones. A shorter or more repetitive token still gates every request, but the write and investigation tools stay off. Put the token in `darling.json` and restart the service:

```json
"mcp": {
  "enabled": true,
  "network": { "encryptedToken": "<output of --encrypt-password>" }
}
```

   On Windows, use `encryptedToken`, which holds the output of `--encrypt-password`. `mcp.network.token` takes the token itself, or an `env:NAME` or `file:PATH` reference, and suits Linux and the compose container, where there is no DPAPI. Leave `mcp.network.listen` out to keep the server on loopback. `--configure-network` makes a 32-character token, and the [Darling network endpoints page](darling/network-endpoints.md#mcp-endpoint-assistant-over-the-lan) has a PowerShell command that makes one. If you lose the token, run `--print-mcp-token` elevated on the service host.

   To serve local clients with no token, set `mcp.allowTokenlessLoopback` to `true` and leave the token out. Darling then serves the read tools only, and logs a line at every start saying so. The setting applies only when no token is configured: with a token in `darling.json` it changes nothing, the token gates every request, and a token that clears the floor (at least 16 characters, with at least 6 different ones) serves the write and investigation tools as `mcp.allowWrites` and `mcp.allowInvestigations` say.
3. Register with Claude Code. Send the token as a header on every request:

```
claude mcp add --transport http --scope user sql-monitor-darling http://localhost:5152/ --header "Authorization: Bearer <token>"
```

   Replace `<token>` with your token. A project's `.mcp.json` must read the token from an environment variable, because project files get committed. The [Darling MCP configuration page](darling/configuration-mcp.md#mcp) shows how. The command above puts the token on the command line in the same way, so the note under the Lite step applies to it too.

**Proof**, in the service log:

```
Starting MCP server on http://localhost:5152 (loopback only) — enabled/port from the control plane (config.config_service)
```

And this command shows a listener on port 5152:

```powershell
Get-NetTCPConnection -State Listen | Where-Object LocalPort -eq 5152
```

The Viewer's Settings has a **Copy Setup Command** button. It puts the command on your clipboard with the port that you configured. Replace `<token>` with the output of `--print-mcp-token`.

**Proof:** `claude mcp list` shows `sql-monitor-darling` as connected. `/mcp` in a new Claude Code session lists the Darling tools, such as `list_servers`, `get_fleet_overview`, `get_wait_stats` and `analyze_server`. The server reports its own tool count in its instructions and in `tools/list`. The write tools add more tools when you turn them on. Ask the client "what servers are being monitored?" and it must answer from your store.

Two details save a round of guessing:

- The endpoint is the root path (`http://localhost:5152/`), not `/mcp` and not `/sse`.
- The transport is stateless Streamable HTTP. Each request is self-contained, so a client that does not echo an `Mcp-Session-Id` still works.

#### GitHub Copilot in VS Code

GitHub Copilot in VS Code can use Lite or Darling as an MCP server. The steps are the same for both editions. Only the URL and the token differ.

1. Open the `mcp.json` file that holds the entry. VS Code reads two places. A workspace file is `.vscode/mcp.json` in the folder you opened. A user file applies to every workspace: run **MCP: Open User Configuration** from the Command Palette to open it. You can also run **MCP: Add Server**, choose **HTTP**, and let VS Code write the entry. Pick the user file for a setup you keep to yourself, because a workspace file is usually committed.
2. Add the server with the token as a prompted input, so the token is not in the file. For Darling:

```json
{
  "inputs": [
    {
      "type": "promptString",
      "id": "darling-token",
      "description": "Darling MCP token",
      "password": true
    }
  ],
  "servers": {
    "darling": {
      "type": "http",
      "url": "http://localhost:5152/core",
      "headers": {
        "Authorization": "Bearer ${input:darling-token}"
      }
    }
  }
}
```

   VS Code asks for the token the first time it starts the server, hides what you type, and keeps it in its own secure storage. The file holds only the name `darling-token`. The top-level key is `servers`, not `mcpServers`. That is the VS Code shape, so an entry copied from a `.mcp.json` written for another client needs the key changed.
3. Start the server. VS Code starts an MCP server only when chat needs it. If chat says the tools are not available, run **MCP: List Servers**, choose `darling` and start it. The same list can stop or restart the server. It can also show the server's output, which is where a `401` or a refused connection shows up.
4. Check that the tools loaded. Open the tools picker in Copilot Chat. The `darling` server is listed with its tools, such as `list_servers`, `get_wait_stats` and `get_blocking`. Use a Local chat session in Agent mode. A Copilot CLI (background) session does not read `.vscode/mcp.json`. It cannot see the server. Ask mode does not call tools. Then ask `#list_servers which SQL Servers is Darling monitoring?` and expand the tool call to see that it came from `darling`. The `#` names the tool. A vague question such as "what servers are being monitored?" can make Copilot describe the `mcp.json` file instead of asking the server.

##### Why Darling uses /core

VS Code allows at most 128 tools in one chat request. Over that, the chat fails with "Cannot have more than 128 tools per request." Darling's root URL (`http://localhost:5152/`) serves 213 tools even with the write tools off, which is too many.

The `http://localhost:5152/core` URL serves a subset of 75 tools. They are the diagnostic reads an assistant needs to investigate a server. A tool outside that set fails on `/core` as an unknown tool, the same as a tool that is switched off.

Tools from every other MCP server enabled in the same chat count toward the 128 as well. A chat that also uses other servers has less room. Turn tools off in the picker if you reach the cap.

##### The /lean URL

Many clients load every listed tool into the model's context before the first question. The `http://localhost:5152/lean` URL lists six tools: the four entry tools that `/core` starts from, `find_tools` and `call_tool`. Use `find_tools` to find the tool a question needs. Use `call_tool` with that tool's name and arguments to run it.

`call_tool` runs read tools only. It runs the tool as a direct call would, with the same argument checks, output filters and timing records. A tool that writes is refused with a pointer to `/`. `/lean` serves the same tools as `/` for the same token, so a tool that `/lean` does not list can still be called by name. Only `call_tool` is new, and it is served on `/lean` alone.

##### A reader token for Copilot

A named token with the `reader` role fits Copilot well. A `reader` token sees the reads and nothing else: no write tool, no server admin tool and no investigation tool.

Give each Copilot user an entry under `mcp.tokens` in `darling.json`, for example `{ "name": "copilot-dba1", "token": "file:/run/secrets/darling/mcp-copilot-dba1", "role": "reader" }`. That user pastes the token when VS Code prompts. The entry can also set `dataDetail` to `maskLiterals` or `metadataOnly` to narrow what the answers carry. See `tokens` on the [Darling MCP configuration page](darling/configuration-mcp.md#mcp).

##### Lite with Copilot

Lite listens on port `5151` and has no `/core` URL. Point Copilot at its only URL, `http://localhost:5151/`. Use the same entry with that URL and a `lite-token` input. Paste the token from Lite's Settings, Access, **Copy Token**.

Lite does not need `/core`. Its code defines 131 tools in all. The default list leaves out the twenty-one write tools, the three server administration tools and the three tools that claim, report and correct on investigation requests. That leaves 104 by default, well under 128. The most it serves at once is 128 (the write and server administration tools on, the three investigation tools off, because they are served only while writes are off), which is exactly the cap. The cap still counts every other MCP server in the same chat.

These steps were checked with VS Code and Copilot Free against a Darling service, where the server loaded its 75 `/core` tools and answered `list_servers`. Lite was not checked in Copilot, and the Lite steps follow the same entry with Lite's URL.

A Copilot Business or Enterprise user needs their admin to allow the "MCP servers in Copilot" policy. GitHub describes it in [Configure MCP server access for your organization or enterprise](https://docs.github.com/en/copilot/how-tos/administer-copilot/manage-mcp-usage/configure-mcp-server-access).

#### Ask a question

Open a new Claude Code session and ask questions like:
- "What servers are being monitored?"
- "What are the top wait types on my server?"
- "Are there any blocking or deadlock issues?"
- "Show me CPU utilization for the last 4 hours"
- "What are the most expensive queries by CPU?"

### Available Tools

**Lite** exposes more than 100 tools. **Darling** exposes more than 200. The deprecated **Dashboard** exposes more than 60 (see the README inside the [frozen source zip](../deprecated/README.md)). Most of Lite's tool names are also in Darling. Darling has many more. They are the PostgreSQL reads, Custom Views, custom alert rules, query tags, collector control, agent actions, investigation reads and fleet-wide reads.

Of Darling's tools, `mcp.allowWrites` with a token serves the write tools. `mcp.allowServerAdmin` adds the server administration tools (`add_servers`, `edit_server`, `remove_server` and `set_server_action`), the alert source login tools (`add_alert_source`, `rotate_alert_source` and `remove_alert_source`), the password key tools (`new_password_key` and `reset_password_key`), the personal token tools (`mint_personal_token`, `revoke_personal_token` and `get_personal_tokens`) and the web access tools (`create_web_access_group`, `update_web_access_group`, `rotate_web_access_group_token`, `delete_web_access_group` and `set_advanced_web_access`) with the group list `get_web_access_groups`. `mint_personal_token` makes reader tokens only, and a call made with a personal token is never offered the personal token tools. `mcp.allowInvestigations` with a token adds the investigation tools, and only while `mcp.allowWrites` is off. Those three rules describe the legacy token and the unnamed setups. A named token follows its role instead, as "Named tokens and the switches" below says. A service started before an upgrade reports the older, smaller tool list until you restart it.

The table below names the main tools, not all of them. The `tools/list` call on a running server gives the full list. For Darling, [MCP tools and their store tables](darling/mcp-tool-tables.md) lists every tool and the store tables that it reads.

By default Lite serves only read tools. Its twenty-one write tools are served when `mcp_allow_writes` is `true` in `settings.json`. They are `mute_analysis_finding`, `unmute_analysis_finding`, `set_notification_route_enabled`, `delete_notification_route`, `create_notification_route`, `update_notification_route`, the four mute rule tools (`create_mute_rule`, `update_mute_rule`, `delete_mute_rule` and `set_mute_rule_enabled`, the same names as Darling's, saved through the same code as Manage Mute Rules), the eight query tag tools (`create_query_tag`, `update_query_tag`, `delete_query_tag`, `assign_query_tag`, `unassign_query_tag`, `create_query_tag_rule`, `update_query_tag_rule` and `delete_query_tag_rule`), `set_server_excluded_databases` (replaces one server's excluded databases, as Manage Servers does), `reset_collector_schedules` (puts the default schedule, or one server's own schedule, back to the shipped defaults; its read, `get_collector_schedules`, is always served), and `update_alert_settings` (a partial update of the alert settings Settings > Alerts edits, in the shape `get_alert_settings` returns). Restart Lite after you change it. Three more tools are server administration tools: `add_servers` (adds servers from the same JSON `--add-server` reads, and saves a SQL login's password the way it does), `edit_server` (changes one server's settings as the Edit Server window's Save does, and tries a changed connection before it saves) and `remove_server` (removes one server as Manage Servers does). They need `mcp_allow_server_admin` set to `true` as well as `mcp_allow_writes`, the twin of Darling's `mcp.allowServerAdmin`. Lite logs one Warning line at start when they are served and one Critical line when they are asked for and stay off. While the setting is off, a call to a write tool fails as an unknown tool. Mutes that already exist stay in force. The write tools also need the MCP token: with `mcp_allow_tokenless_loopback` on, they stay off whatever this setting says, and Lite logs one Critical line. Any client that has the token can use them when the setting is on.

When your MCP client supports the 2026-07-28 revision's input-required flow and declares elicitation, six of those write tools ask you one yes or no question before they act, and the question names what will change: `delete_mute_rule`, `delete_notification_route`, `delete_query_tag`, `delete_query_tag_rule`, `reset_collector_schedules` and `remove_server` ([#9562](https://github.com/erikdarlingdata/PerformanceMonitor/issues/9562)). Answer yes and the tool runs. Answer no, or dismiss the question, and nothing changes and the tool answers `declined`. The server stays stateless: the client sends the same call again with your answer and the question's `requestState`. Your yes counts only for the question that was asked: an answer that arrives without that state, with the state of a different tool or different arguments, with an altered or expired state (it is good for 10 minutes), or with a state an earlier answer already used, is asked again and nothing runs. Restarting Lite drops the questions still waiting, so a retry after a restart is asked again. `delete_query_tag` keeps its own `confirm_required` step for a tag with children, assignments or rules, and a yes does not set its `confirm`. A client that does not support that flow, or does not declare elicitation, gets no question and the tool runs as before. `mcp_allow_writes` and `mcp_allow_server_admin` still decide whether a tool is served at all. Lite has no agent-action calls, so no call is skipped as an agent's.

Two more file settings, both off or at `full` by default and read at start (restart Lite after a change). `mcp_allow_investigations` serves the three tools that claim, report and correct (`claim_investigation_request`, `submit_investigation_report` and `correct_investigation_report`) only when it is `true` AND `mcp_allow_writes` is `false`; with both on, those three stay off and Lite logs one Critical line. The three that claim, report and correct also need the MCP token, so with `mcp_allow_tokenless_loopback` on they stay off, and Lite logs one Critical line. The two investigation reads (`list_investigation_requests` and `get_investigation_reports`) are ordinary reads, served in every configuration as Darling serves them: with no request open they answer an empty list. `mcp_data_detail` sets how much collected data the tool answers hand out: `full` (the default), `maskLiterals` (statement text keeps its shape with every literal replaced) or `metadataOnly` (statement text, error text, plans and input buffers are withheld, and logins and host names are masked, each as `login#` or `host#` plus 8 hex characters of a keyed hash that is the same in every answer from one store; Lite keeps its key in Windows Credential Manager). Any other word keeps the MCP endpoint off and the log names the accepted words.

One more file setting guards the server admin tools. `add_servers` and `edit_server` refuse Windows authentication over a connection whose server identity is not verified, before any connection is tried, because Windows authentication presents the Windows account Lite runs as to the host the caller names. "Not verified" means `trust_server_certificate` is true or `encrypt_mode` is `Optional`. The answer has status `invalid` and says what to change: use SQL authentication, or leave `trust_server_certificate` false and use `encrypt_mode` `Mandatory` or `Strict`. `mcp_allow_windows_auth_over_unverified_tls` set to `true` in `settings.json` lets them accept it. It is off by default, read at start (restart Lite after a change), has no Settings window control, and is never brought in by Import Settings. SQL authentication and verified connections are not affected, and `edit_server` checks the rule only when an edit changes `host`, `auth`, `trust_server_certificate` or `encrypt_mode`. The `--add-server` command is not gated. It is the twin of Darling's `mcp.allowWindowsAuthOverUnverifiedTls`. `encrypt_mode` `Strict` ignores `trust_server_certificate`: it needs a server that supports TDS 8.0 and a certificate that this machine trusts. A connection test of a `Strict` entry that fails in the transport (a reset connection or a certificate this machine does not trust) says so after the driver's text. An error the server sent, such as a login failure, and a failure before any connection is made, such as a secret that cannot be read, get no such line.

Darling has its own switches, under `mcp` in `darling.json`. All of them default to off, except `mcp.dataDetail`, which defaults to `full`, and `mcp.allowAgentMuteRules`, which defaults to on. A change needs a restart of the service:

- `mcp.allowWrites` serves the tools that change the monitoring store's configuration, such as alert settings and notification routes, mute rules, custom alert rules and Custom Views.
- `mcp.allowServerAdmin` also serves `add_servers`, `edit_server`, `remove_server`, `set_server_action`, `add_alert_source`, `rotate_alert_source`, `remove_alert_source`, `new_password_key`, `reset_password_key`, `mint_personal_token`, `revoke_personal_token` and `get_personal_tokens`, and the web access tools (`create_web_access_group`, `update_web_access_group`, `rotate_web_access_group_token`, `delete_web_access_group` and `set_advanced_web_access`) with the group list `get_web_access_groups`. It has no effect while `mcp.allowWrites` is off.
- `mcp.allowInvestigations` serves `claim_investigation_request`, `submit_investigation_report`, `correct_investigation_report`, `post_investigation_message`, `declare_change_window`, `clear_change_window` and the 16 agent action tools. It works only while `mcp.allowWrites` is off. The two change window tools write a change window in the monitoring store. An agent token's calls to them are refused while `mcp.allowAgentMuteRules` is off. Nine of the 16 agent action tools change the monitoring store. Seven act on a monitored server.
- `mcp.allowAgentMuteRules` lets an agent token create, change, enable, disable and delete a mute or digest rule with no claim. It also lets an agent token call `declare_change_window` and `clear_change_window`. It has no effect unless `mcp.allowInvestigations` serves the agent. Set it to `false` to refuse those calls. The agent token is still served both change window tools, but each call is refused. See [Agent dispatch](darling-agent-dispatch.md#mute-and-digest-rules-without-a-claim).
- `mcp.dataDetail` sets how much collected data the answers hand out: `full` (the default), `maskLiterals` or `metadataOnly`. These mean the same as Lite's `mcp_data_detail`.
- `mcp.requestTimingLog` is for diagnosing a slow first byte. On, each MCP HTTP request adds one line to `darling-mcp-timing_yyyyMMdd.log` in the service log folder: when the service first saw the request, how long until its first response byte and its end, the HTTP status, the MCP method and tool name, and the connection id. It holds no arguments, body or token. A request refused before the MCP step (400, 401, 403, 415 or 429) gets no line: a `# refused status=<code> n=<count>` line, written at most once a minute, counts them. Off by default.

The write tools and the investigation tools need the token, and every request must present it, loopback included. Without a token that is at least 16 characters with 6 different ones, they stay off, and the service log says why. While a switch is off, a call to its tools fails as an unknown tool. The [Darling MCP configuration page](darling/configuration-mcp.md#mcp) lists each key.

#### Named tokens and the switches

With `mcp.tokens` set, each named token is served the tools of its role, and the switches above do not change that. A named `operator` token gets the write tools while `mcp.allowWrites` is `false`. It gets the server administration tools, the web access group tools among them, only when `mcp.allowWrites` and `mcp.allowServerAdmin` are both on. A named `agent` token gets the investigation tools and the agent action tools while `mcp.allowInvestigations` is `false`. A named `reader` token gets the read tools and nothing else. The token floor applies to each named token. See [Named tokens](darling-agent-dispatch.md#named-tokens-an-operator-agents-and-readers-on-one-service).

#### Personal tokens

With `mcp.personalTokens` on, a person signed in to the Darling web dashboard with OpenID Connect makes their own MCP token on the **My MCP tokens** page. It looks like `dpt1_` followed by a 16-hex id, an underscore and a 43-character secret. The page shows the value once, at creation, and never again.

- A person with a read-only seat makes `reader` tokens. An admin seat makes tokens up to `mcp.personalTokens.adminRole` (`reader` by default; `operator` is opt-in and gets the write tools whatever `mcp.allowWrites` says). A personal token never has the `agent` role and never gets the investigation tools.
- A token has a name of 1 to 64 of `A-Za-z0-9._:-`. The name cannot be `web`, `mcp`, `cli`, `viewer`, `invalid`, `unclaimed` or `legacy-token`, whatever its case. It is unique per person among their live tokens, and that check is case-sensitive.
- A token lives at most `maxLifetimeDays` (30 by default) and a person holds at most `maxTokensPerPerson` (5 by default).
- Write log lines, store rows and journal actors name the caller as `personal token <name> of <subject>`, for example `personal token ci of alice@example.com`. The slow-read and latency records carry only the MCP client's own name, not the token identity.
- The token goes in the same `Authorization: Bearer` header as any other. A refused personal token gets the same 401 as a wrong token.

The service still needs a file token (`mcp.network` or `mcp.tokens`) to start the MCP server, and that file token keeps working when the identity provider or the store is down. See [Personal tokens](darling/configuration-mcp.md#personal-tokens) for the settings and [Personal MCP tokens](darling/security.md#personal-mcp-tokens) for storage and revocation.

#### Where Lite and Darling differ

Four differences are intended. Do not assume the two products match on them.

- **The tokenless opt-out.** In Lite, `mcp_allow_tokenless_loopback` on makes Lite ignore its stored token and serve the read tools only. In Darling, `mcp.allowTokenlessLoopback` applies only when no token is configured. A configured token still gates every request and serves the tools its switches say.
- **The investigations arm.** With `mcp_allow_investigations` on, Lite serves 3 tools that change state: `claim_investigation_request`, `submit_investigation_report` and `correct_investigation_report`. With `mcp.allowInvestigations` on, Darling serves 22: those three, `post_investigation_message`, `declare_change_window`, `clear_change_window` and the 16 agent action tools.
- **The server registry.** The Darling web dashboard lets a person with the edit seat add and edit servers. The Darling MCP tools for the same work need two switches, `mcp.allowWrites` and `mcp.allowServerAdmin`, so an edit seat is not enough there. Lite has no MCP tool that changes its server list.
- **A bad setting value.** In Lite, a setting value that is not valid, such as an unknown `mcp_data_detail` word, leaves the MCP endpoint off. In Darling, an unknown `mcp.dataDetail` word makes the service serve `metadataOnly`, and the log carries a warning.

#### Investigation tools (Lite)

The four investigation tools let your own agent pick up an alert, look into it with the read tools and report back. Lite runs no agent; you bring one (a starter set of instructions for it is in [Lite/AGENTS.example.md](../Lite/AGENTS.example.md)).

- **Turn them on.** Set `mcp_allow_investigations` to `true` and leave `mcp_allow_writes` at `false` in `settings.json`, then restart Lite. `claim_investigation_request`, `submit_investigation_report` and `correct_investigation_report` are served only in that combination. With both settings on, those three stay off and Lite logs one Critical line; turn writes off to get them. With `mcp_allow_investigations` off, a call to any of them fails as an unknown tool, while `list_investigation_requests` and `get_investigation_reports` answer in every configuration.
- **Pick the alerts.** In a notification route's dialog, set **Agent investigation** to `Investigate` on the routes whose alerts your agent should look at. `Off` stops it for that route; `Inherit` takes the setting from a less specific route. The route also sets a limit per hour and per day, and how long a claim lasts.
- **The tools.** `list_investigation_requests` lists the open requests. `claim_investigation_request` takes one and returns its brief (what fired, what changed, earlier reports and the next calls to make), a `claim_id` and a lease. `submit_investigation_report` returns the agent's verdict (`real`, `false_positive` or `needs_person`), root cause, the calls it made as evidence and a summary. `correct_investigation_report` adds a dated correction to a report after the request is closed (see "Correcting a report" below). `get_investigation_reports` reads the reports, their corrections and the journal back.
- **Correcting a report.** The agent that submitted a report can add dated corrections to it after the request closes. Call `correct_investigation_report` with the `request_id`, the report's `claim_id` and the `text` of the correction. The text is 1 to 4,000 characters. A report holds at most 10 corrections. A correction is never edited or deleted, and the report itself does not change. `get_investigation_reports` lists the corrections beside the report, oldest first, with the text masked as the root cause is. The status word is `corrected`, `invalid`, `not_found`, `not_reported` (the request has no report yet), `not_yours` (the `claim_id` is not the report's), `corrections_capped`, or on Darling `claim_not_token` (a different named token made the report).
- **The flow.** Alerts of one server and one alert family join one request while they keep firing: each within 30 minutes of the request's latest alert, up to 4 hours after its first. The agent lists, claims, makes the calls the brief names and submits one report under its `claim_id`. To keep a request past its lease it claims again with the same `claim_id`. A request takes at most three claims and then expires.
- **Anyone with the token can claim.** The two tools that claim and report need the MCP token, so any client that has it can claim and report on requests; the two reads are served to every client the server serves. A claim only stops two agents working one request; it does not say who the agent is. Reports are what an agent said, not findings.
- **What Lite has and does not have.** Lite has these five investigation tools: `list_investigation_requests`, `claim_investigation_request`, `submit_investigation_report`, `correct_investigation_report` and `get_investigation_reports`. Lite does not have `wait_for_investigation_requests` or `get_investigation_evidence`, which Darling has. A Lite agent lists requests on a timer and reads evidence with the read tools that its brief names. Lite has no tool that changes alert settings or a monitored server for an agent, and no `agent_action` argument. Its route dialog offers only Off, Inherit and Investigate. The Darling page [Agent dispatch](darling-agent-dispatch.md) describes the action levels that Darling adds.
- **What it cannot do.** The agent investigates; it changes nothing on a monitored server and proposes no action (`action_proposals` is refused). An optional `proposed_note` stays pending until a person approves it in Lite (Settings, Review Agent Notes) or in the Darling Admin page's Pending Notes tab; a pending or rejected note never reaches a later brief, and a note that expires (90 days after it was proposed) stops reaching briefs and is no longer listed.
- **Data detail.** `mcp_data_detail` masks briefs and reports the same way it masks every other answer. At `metadataOnly` a login or host is the same `login#` or `host#` pseudonym in every answer, brief and webhook from one store (#6066); a brief claimed before that release keeps its per-brief numbers.

| Category | Tools |
|---|---|
| Discovery | `list_servers`, `find_database` |
| Query text search (Darling) | `find_queries_by_text` (finds the statements whose text holds a piece of text, such as a table name. Name a server and it searches Query Store text and the plan-cache text of the raw tier. Each source has its own horizon and its own 4 second budget. The Query Store text is read through its opt-in trigram index (`queryStoreTextTrigramIndexEnabled`, or `update_service_flags` `query_store_text_trigram_index_enabled`, which wins and needs no restart) when that index is ready, which makes a rare pattern fast. The plan-cache text of that server is read through the plan-cache text index (`queryTextTrigramIndexEnabled`) when that index is ready: the matching texts are found first and the server's samples read by them (`sample_read` is `probe`), and a pattern more than 1,000 texts contain, or a text match that takes more than a second, tests each text instead (`sample_read` is `plain`). Leave the server out to search the plan-cache text of every server, which is served only when the opt-in trigram index (`queryTextTrigramIndexEnabled`, or `update_service_flags` `query_text_trigram_index_enabled`, which wins and needs no restart) is ready. It reads the newest samples first and tests each one's text, and a page that fills there, or a raw tier with no more samples than that read takes, is the answer (`sample_read` is `lookup`, `matched_texts` is null). Otherwise the matching texts' digests are bound to the sample read (`sample_read` is `probe`, `matched_texts` says how many), which the sample index the same option builds on `query_stats` serves on uncompressed chunks; a pattern more than 1,000 statements contain (`sample_read` is `join`), or one whose matching texts were not found in time (`lookup`), is searched on newest first in spans of a bounded number of samples and can reach the 4 second budget and report `stopped` with the newest part searched. Each source reports `ok`, `empty`, `stopped`, or `not_searched` (Query Store text, in the all-servers scope). A statement the sensitive-statement filter withholds is listed with the withheld marker in place of its text. It is refused when `mcp.dataDetail` hides statement text) |
| Tool guides | `get_tool_guide` (the long-form reading guide of a tool whose description ends "Reading guide: get_tool_guide.", and cross-tool topics; both editions) |
| Tool search | `find_tools` (searches the tools the connection can call; both editions) |
| Health | `get_server_summary`, `get_collection_health`, `get_daily_summary` |
| Collector schedules | `get_collector_schedules`, and with writes on `reset_collector_schedules` (Lite has no per-collector database scope, so Darling's database column is not returned) |
| Store health (Lite) | `get_store_health` (Lite's own store, not a monitored server: data against the reset point (`hot_store_reset_mb`, 512 MB by default), file size against twice that, archive files, the history of archives, resets and cleanups, and rows per table) |
| Slow calls | `get_slow_mcp_calls` (the monitor's own MCP calls that took 2 seconds or more, newest first, and per-tool figures since the service started: count, mean, max, p50, p95, p99, slow calls, errors and slow_rows_unwritten, the slow calls whose row was not written to the local store or failed to build, so they count there and are missing from the list. Each slow call carries its tool, outcome, total and lock-wait time, reply bytes, the window asked for, and the process working-set peak and DuckDB's memory peak while it ran (the figures the compaction history carries, covering the whole process, so overlapping calls share them, and sampled from 250 ms into the call). Only `get_query_store_top` also splits hot-store time from archive time; the split reads null elsewhere. Argument values are never stored. Rows are kept 7 days, at most 1000) |
| Alerts | `get_alert_history`, `get_alert_settings`, `get_mute_rules`, and in Darling `get_known_patterns` (the entries you wrote about alerts that recur) and, with writes on, `create_known_pattern`, `update_known_pattern`, `delete_known_pattern` |
| Daily Health Report (Darling) | `get_daily_health_report` (one day's report on every server: bands, alerts, failed Agent jobs, backup and CHECKDB gaps, low disk and collection problems, read from the store and sent nowhere) and, with writes on, `send_daily_health_report_now` (sends the report now through the alert routes) |
| Waits | `get_wait_stats`, `get_wait_types`, `get_wait_trend`, `get_waiting_tasks` |
| Queries | `get_top_queries_by_cpu`, `get_top_procedures_by_cpu`, `get_cpu_by_database`, `get_load_by_caller`, `get_query_pileups`, `get_query_store_top`, `get_query_store_aborts`, `get_query_store_query_history`, `get_forced_plans`, `get_query_store_hints`, `get_query_duration_trend`, `get_query_trend`, `get_resource_use_by_tag` |
| Identity capacity (Darling) | `get_identity_capacity` (how full each identity column is, as percent used, inserts left and the days until it runs out. A warning band starts at 70 percent and a critical band at 90. A scanned database with nothing above 10 percent reads as clean. A database that was not scanned is not listed. A column an Identity Capacity exclusion covers is listed with `excluded` true and is not counted) |
| PerfCast saved projections (Darling) | `get_saved_perfcast_projections` lists a server's saved PerfCast projections with its marks of resolved, or one saved projection in full (its inputs, hourly band, per-hour top consumers and per-limit headroom), each cut to the response budget with an `offset` that reads the rest. Continuation is best effort: `offset` is a position in the answer as it stands at each call, so a projection saved, a mark made, removed or seen, or a check recorded between pages shifts what follows, and the next page can repeat or skip an entry. A projection appears only once `save_perfcast_projection` saves one, so the list is empty until then. The service checks each saved projection with a decision against what happened every hour, and the list shows each one's checks_total, checks_missed, inner_coverage and outcome, with the server's success count on every page. Only whole hours that start at or after the save are checked and scored. A miss is judged from the stored actual and the saved band at the tolerance in force now, and a cpu_p95 band measured at zero width can miss. A measured hour at or over the limit is a crossing and scores the decision once 90% of its window is measured. With no measured crossing the decision is scored only when every hour of its window was measured, else it is not scored. With writes on, `save_perfcast_projection` computes a server's CPU projection as of now, as `get_headroom_projection` does with the same arguments, and saves it in one transaction: its inputs, every projected hour of `cpu_p95` with its 80% and 95% band and of `cpu_mean`, the CPU headroom row, the top 5 consumers of each kind per hour of the week, and at 1x the decision a later check scores (any other multiplier is a what-if with no decision). A quiet server is saved with every hour, so its decision is checked too. `mark_perfcast_problem_resolved` hides a problem's highlight with an optional reason and answers the mark it wrote, `dismiss_perfcast_problem` dismisses one that came back and `remove_perfcast_problem_mark` removes a mark made by mistake. A problem key is `kind:detail`, and its kind must be one PerfCast raises (`cpu`, `storage`, `worker_threads`, `file_size`, `database_size`, `edition_cores`, `edition_sockets`, `edition_memory`, `databases_per_instance`, `identity_column` or `maintenance`). A name in the detail has every byte outside `A-Za-z0-9._/-` as `%XX`, and a detail too long for the 200-character key is its SHA-256. A mark never changes a projection. `get_headroom_projection` names each problem it raises with its `problem_key`: `cpu:crossed` when the CPU state is reached_at_today, and `storage:database:file` for each listed data file at or projected to reach its limit, the same key on every read. A file whose database or logical file name was collected empty raises none. A marked problem keeps every number and carries its `mark` and `highlighted`, false while the mark is hidden or dismissed again. The service's hourly rule pass reruns the CPU and storage rules with the read's defaults for every mark not dismissed again and not checked in the last 20 hours, and records a sighting or a check. A check means the rule evaluated the key and did not raise it: a mark whose key it did not evaluate (no counted CPU hour in the last 3 days, a file left out of the projection, such as one with no size sample in the last 3 days, a file with no date, a storage read that failed, or a key no rule makes) records neither, so a gap in collection never reads as a resolution. A problem still in the data 7 days after its mark comes back once. `confirmed_by_data` is true once a check at or after day 7 has not seen the problem, false when a sighting at or after day 7 has, and null until such a check, and `marks_summary` counts the confirmed marks apart. The SQL Server limits raise no problem key yet |
| Identity capacity exclusions (Darling) | `get_identity_capacity_exclusions` lists the identity columns excluded from Identity Capacity; `set_identity_capacity_exclusion` excludes one column on one server or every server (the database by name or `LIKE` pattern, with a reason) and `remove_identity_capacity_exclusion` removes one. For a column whose values are assigned by hand, so its percent used does not mean the table is running out |
| PerfCast maintenance jobs (Darling) | `get_maintenance_jobs` lists one server's Agent jobs tagged as maintenance, each with its kind, the server-local time it must finish by and its maintenance window projection: at what data growth the job's run stops fitting before that time. `set_maintenance_job` tags one job (backup, integrity_check, index_maintenance or other, with a finish time as HH:mm) and `remove_maintenance_job` removes a tag. Both writes record who made the call from the caller's token, and an agent investigation can never call them |
| Active Queries | `get_active_queries` |
| CPU | `get_cpu_utilization` |
| CPU, storage, limits and maintenance window headroom (Darling) | `get_headroom_projection` (each data file's used size projected over the lookahead from its latest reading along a 14-day least-squares line, with a Student t prediction band centered on the fitted line, judged against its first limit (allocated size when it cannot grow, max size, the 16 TB cap, or its volume's free space as if it were the only file growing there), with a date only when the 14-day line has 7 samples and the 60-day line sits inside its 95% band, the nearest files listed and left-out files counted per reason, naming fewer per reason when their names would pass 6,144 bytes, a projected used size held at 0 MB, limits, file name and volume read from each file's newest row, and the hourly CPU projection for up to 28 days ahead with an 80% and a 95% band, the CPU limit at 80% of today's CPUs, and the queries multiplier at which the projected weekly peak reaches it, up to the highest load the server has shown. Hours of the week and of the day, and days, are the server's local clock when its UTC offset was captured, else UTC. No band, no quiet answer and low confidence when the history covers fewer than 14 days of 12 or more counted hours. A band also needs used hours in at least 20 of the 24 hours of the day. A collector that misses the same hours every day gets a low-confidence answer with no band and no quiet sentence. An hour counts at 30 distinct sampled minutes by sample time, and on an Azure SQL Database the properties captures are the CPU count samples, so a vCore scale is a CPU count change whenever it was captured, and one whose newest capture names no vCores (a DTU-model objective or an elastic pool) has no count. On every other engine with no cpu_scheduler_stats row in the window, the count comes from the server_properties cpu_count captures. cpu_count_source is cpu_count, vcore_count, server_properties, or null when no count applies. include_hours true adds every projected hour, and days then hours are paged to the response budget by offset and next_offset. With lookahead_days under 7, the state, the date and the quiet answer are judged on the days asked only, and the peak named is the peak within those days. Today's CPU count is the last count sampled before as_of. A reach with growth is never answered at 1.0x. Load hours with no finite Batch Requests/sec are left out of the queries multiplier check and counted in an assumption. multiplier_check carries p95_slope and p95_fit_holds beside the mean's slope, and a 95th percentile fit that fails its own check gives no reach with growth, no date and no quiet answer past today's queries. multiplier_check also carries in_sample_fit_error_points and busy_hour_fit_error_points, the fit's mean miss in CPU points. The multiplier stops at the highest load measured, and no hour is projected past it. History whose last counted hour ends more than 1 day before as_of is low confidence. On the local clock each hour takes the offset in effect at it, so a daylight saving change keeps a daily peak in its local hour (the local_hours assumption, which counts the hours on each clock source when only some fall under a capture whose time zone resolves, and names any projected hour that falls under an older capture on the other source). Hours are whole UTC hours, so an offset that changes by part of an hour (a 30-minute daylight saving change, as on Lord Howe Island) leaves each hour on one side of the change spanning parts of two consecutive local hours, and a local peak can split over two hours, which the part_hour_offset_change assumption states. Days in cpu.days are cut at the server's local midnight. A server with no offset captured is on UTC, where a daylight saving change inside the lookback can flatten a daily peak by up to half its height, which the utc_hours assumption states. since_step on a step that has ended refits from its end. At a multiplier the projected hourly mean is held at the projected hourly 95th percentile, and an hour whose own mean is over its 95th percentile keeps it. The limits section states worker threads, each file and database size, the cores, sockets and memory the edition or tier can use, databases per instance and identity columns against their limits, at most 10 files, 5 databases and 5 identity columns listed, crossed first. The identity columns are read with today's identity column exclusions, so an as_of answer applies them to its historical samples too. A file's 16 TB cap is boxed SQL Server's only, a database's file sizes come from its own latest collection, and without a database states snapshot the databases per instance count is a lower bound with no verdict. The storage and limits sections together take at most 20,480 bytes of every page, the larger listing fewer first, and their notes count the rest. The maintenance windows section projects the Agent jobs tagged with set_maintenance_job over the same lookback ending at as_of, from the job history collected by as_of: the data growth at which each job stops finishing inside its window, at most 5 jobs listed (past their window today first, then crossing it by the lowest growth, then fitting up to 10x, then the rest by name), with jobs_total and jobs_note counting the rest, in at most 5,120 bytes of every page, fewer jobs listed past that. maintenance_status is ok, empty (no job tagged), not_collected (an engine with no Agent job history, such as an Azure SQL Database, tagged or not) or failed (a read threw or the section's reads passed their 20 s deadline), and on all but ok the section is null with a note, while the CPU, storage and limits sections still return. With no counted CPU hour in the window the answer is unavailable and still carries the storage section. cpu.guardrail reads the server's checked saved projections that have a measured band, as known at as_of: when 3 or more of the last 5 checked cpu_p95 hours (each hour counted once) landed outside their 80% band by more than perfCast.guardrailToleranceCpuPoints (default 2), judged at the tolerance in force now, the answer is low confidence, is never quiet and shows its hours with the 95% band only. A projection, not a forecast of plan changes) |
| Memory | `get_memory_stats`, `get_memory_trend`, `get_memory_clerks`, `get_memory_grants`, `get_resource_semaphore` |
| Blocking | `get_deadlocks`, `get_deadlock_detail`, `get_blocked_process_reports`, `get_blocked_process_xml`, `get_blocking_trend`, `get_deadlock_trend` |
| I/O | `get_file_io_stats`, `get_file_io_trend` |
| TempDB | `get_tempdb_trend` |
| Perfmon | `get_perfmon_stats`, `get_perfmon_trend` |
| Jobs | `get_running_jobs` |
| Configuration | `get_server_config`, `get_database_config`, `get_database_scoped_config`, `get_query_store_health`, `get_trace_flags` |
| Server Info | `get_server_properties`, `get_database_sizes` |
| Object/Index Stats | `get_table_index_sizes`, `get_index_usage`, `get_object_locking`, `get_object_usage` |
| Sessions | `get_session_stats` |
| System Events | `get_memory_pressure_events` |
| Latches & Spinlocks | `get_latch_stats`, `get_spinlock_stats` |
| Plan Cache & Scheduler | `get_plan_cache_bloat`, `get_cpu_scheduler_pressure` |
| Long Queries | `get_long_query_completions` |
| Default Trace | `get_default_trace_events` |
| Config Changes | `get_server_config_changes`, `get_database_config_changes`, `get_trace_flag_changes` |
| Schema (Darling) | `get_object_definition` (one table or view: columns, indexes, constraints and triggers, now or as of a time), `get_schema_changes` (what changed in a window, with the diff, the login and the detecting pass), `find_schema_objects` (current objects by name, column, foreign key or definition text). They read the history the `schema_objects` collector keeps, which is off by default; `not_collected` means it has never run for the server. Expression text (`check_definition`, `computed_definition`, `default_definition`, `filter_definition`, `view_definition`) is masked by `mcp.dataDetail`; `definition_contains` is refused at `maskLiterals` and `metadataOnly` |
| Health Parser | `get_health_parser_system_health`, `get_health_parser_severe_errors`, `get_health_parser_io_issues`, `get_health_parser_scheduler_issues`, `get_health_parser_memory_conditions`, `get_health_parser_cpu_tasks`, `get_health_parser_memory_broker`, `get_health_parser_memory_node_oom` |
| Plan Analysis | `analyze_query_plan`, `analyze_procedure_plan`, `analyze_query_store_plan`, `analyze_plan_xml` (these four give each statement `statistics_loaded`: the statistics the optimizer loaded while compiling the statement, from `OptimizerStatsUsage` (the plan does not say which drove the estimates), most-modified first and capped at `statistics_cap`, with `modification_count`, `table_rows`, `modified_percent`, `stale_at_compile` (true when the modification count at compile passed the SQL Server 2016+ automatic update threshold at compatibility level 130 or higher, using the plan's table cardinality: 500 modifications for 500 rows or fewer, otherwise the smaller of 500 plus 20% of the rows and the square root of 1000 times the rows; null when the rows are unknown; a lead about the statistic's state at compile, not a cause of the estimate or plan shape; approximate, because SQL Server counts the rows at the statistic's last update; temp tables use other thresholds, and compatibility levels below 130 use 500 plus 20% of the rows), `last_update` (server local time) and `sampling_percent` as of compile. `statistics_status` says `recorded`, `not_in_plan` or `no_query_plan`), `get_plan_xml`, `get_query_store_plan_xml`, `get_procedure_plan_xml`, `get_active_query_plan_xml`, `get_blocking_plan_xml`, `get_deadlock_plan_xml` |
| Diagnostic Analysis | `analyze_server`, `get_analysis_facts`, `compare_analysis`, `audit_config`, `get_analysis_findings`, `mute_analysis_finding` |
| FinOps (Darling) | `get_finops` (picks a view for one server), `get_finops_inventory` (the Server Inventory for the whole fleet), `get_finops_recommendations` |
| Database protection (Darling) | `get_database_protection` (per database, the last good CHECKDB, the last full backup and the last log backup, each with its age and a state word, plus a summary of which databases are overdue on what. A full backup is overdue after 7 days, a log backup after 60 minutes and CHECKDB after 14 days. A SIMPLE database expects no log backup. A new database is not late yet. Offline, restoring and secondary databases are left out. Azure SQL Database and Managed Instance show the age and are never overdue, and Amazon RDS shows the backup ages and is never overdue on them, but its CHECKDB is judged) |
| Jobs history (Darling) | `get_job_history` (retained SQL Agent job runs for a server or the fleet) |
| Agent alerts (Darling) | `get_agent_alerts` (the SQL Server Agent alerts on an instance, with an `instance_status` that names what they lack: no alert for severities 19 to 25 or errors 823 to 825, an alert with no operator, a disabled alert, and an alert that fired in the window and told no operator) |
| Trends and store history (Darling) | `get_server_trend` (one trend per `metric`, such as total waits, latch, spinlock, or tempdb size), `get_store_query_history` (the Darling store's own statements, hour by hour), `get_store_setting_changes` (changes to the Darling store's own PostgreSQL settings between starts), `get_service_starts` (each start of the service with its build, schema change, migration rungs and error counts), `get_query_repro_script` |
| Server management (Darling) | `add_servers`, `edit_server`, `remove_server`, `set_server_action`, the alert source tools `add_alert_source`, `rotate_alert_source`, `remove_alert_source` and the read `list_alert_sources`, the password key tools `new_password_key` and `reset_password_key`, the web access tools above, the personal token tools `mint_personal_token`, `revoke_personal_token` and `get_personal_tokens` (the answer of `mint_personal_token` holds the token, shown once, and it makes reader tokens only), and the server tag tools such as `create_server_tag` and `assign_server_tag` (`update_server_tag` also reorders a tag among its siblings with `{"move":"up"}` or `{"move":"down"}`), and the query tag tools such as `create_query_tag` and `assign_query_tag`, with the reads `list_query_tags`, `list_query_tag_rules` and `test_query_tag_rule` |
| Investigations (Darling) | The reads `wait_for_investigation_requests` (waits up to 25 seconds for a request), `get_investigation_evidence` (the evidence frozen at the open), `list_investigation_requests` and `get_investigation_reports` are served in every configuration. `claim_investigation_request`, `submit_investigation_report`, `correct_investigation_report` and `post_investigation_message` are served with `mcp.allowInvestigations` and a token while `mcp.allowWrites` is off, or to a named `agent` token |
| Agent actions (Darling) | `force_query_store_plan`, `unforce_query_store_plan`, `evict_cached_plan`, `recompile_module`, `create_plan_guide`, `drop_plan_guide`, `kill_session`, `merge_deadlock_signatures` (counts two deadlock signatures as one) and `undo_plan_change` (undoes an agent's plan force, unforce, plan guide create or plan guide drop), and the reads `get_plan_force_precheck`, `get_compiles_after_evict`, `get_agent_changes` and `get_server_actions`. A person can undo a plan force, an unforce, a plan guide create (the undo drops the guide) or a plan guide drop (the undo re-creates the guide). An eviction, a recompile or a session kill cannot be undone. `set_server_action` (with `mcp.allowServerAdmin`) turns a server's switch on or off. `set_agent_actions_enabled` turns the service-wide agent switch off only: `enabled: true` is refused, because an MCP client must not give agents back the actions a person took away, and a person turns it on in the Viewer (Agent changes) or the web dashboard. `undo_agent_change` undoes one agent change that is not a plan force or unforce (a mute rule, a custom alert rule, a threshold override or a deadlock signature merge) by its `called_id` from `get_agent_changes` |
| People (Darling) | `get_people` lists the people an administrator named. Each person shows their identities and their grants. Each identity shows its kind, web or Slack, and never the sign-in key or the Slack ids. A grant is a capability for one server, one tag or the fleet. It is a read only. No MCP tool changes a person, an identity or a grant. An administrator does that in the Viewer or on a signed-in admin web seat. Only the `approve` grant is read today: it decides who can approve an action that an agent proposes. |
| Collector control (Darling) | `get_collector_schedules`, `get_collector_cost`, `enable_collector`, `disable_collector`, `set_collector_frequency`, `set_collector_retention`, `set_collector_run_at`, `set_collector_databases`, `reset_collector_schedules`, `run_collectors_now`, `update_service_flags` |
| Collection state (Darling) | `get_collection_state`, `get_server_settings`, `pause_collection`, `resume_collection`, `disable_server`, `enable_server`, `set_server_excluded_databases`, `set_server_xe_session_databases`, `test_connection`, `analyze_now`, and `purge_now` (needs `confirm`) |
| Quiet windows (Darling) | `set_quiet_window` and `clear_quiet_window` set and end a time-boxed mute for one server or the whole fleet |
| Database state expectations (Darling) | `get_database_state_expectations` lists each database with its current and expected state; `set_database_state_expected` sets, ignores or clears one (the Viewer's database state override editor) |
| Investigation admin (Darling) | `write_investigation_note` (a note a person stands behind, approved as written), `approve_investigation_note` and `reject_investigation_note` (decide a pending agent note), `close_investigation_request` (close an open, claimed or reported request with a reason), `start_practice_request` (replay a judged case), `save_environment_profile` (the profile text of the fleet, one server or one tag; a blank text removes it) and `record_investigation_feedback` (right, partly or wrong on a report). Served with `mcp.allowWrites` and a token, or to a named `operator` token, and never to an investigation agent. The answer shows the row before and after. The first four have no undo, as the web has none. Close a practice request with `close_investigation_request`. Restore a replaced feedback record by recording its 'before' again. Restore a profile edit by saving the answer's 'before' profile text again |
| Mute rule purge (Darling) | `purge_expired_mute_rules` deletes every expired mute rule (the Viewer's Purge Expired) and returns each rule it deleted |
| Custom alert rules (Darling) | `create_custom_alert_rule` and `update_custom_alert_rule` take no server argument. A rule applies to every monitored server unless its definition carries a `scope`: `{"scope":{"mode":"servers","servers":["<server name>"]}}` limits it to the named servers, and `{"scope":{"mode":"tag","tagId":<fleet tag id>}}` to the servers assigned that fleet tag (#6455) |
| Alert tuning (Darling) | `backtest_custom_alert_rule` (where a rule fired over stored history), `set_alert_threshold_override`, `dismiss_alert_history` and `restore_alert_history`, and route tools such as `create_notification_route`, `update_notification_route`, `set_notification_route_fallback`, `update_notification_channels` (the default SMTP, Teams, Slack, generic webhook and PagerDuty channels the Viewer sets in Settings > Notifications; secrets are sealed and never shown), `send_test_notification` (sends the Viewer's test message to one channel from the service and answers with the delivery result), and the webhook signing key tools `generate_webhook_signing_key` and `remove_webhook_signing_key` |

#### Finding a tool with find_tools

Many clients load every tool definition before the first question. `find_tools` lets the model ask for the few tools a question needs. Pass words in `query`. A tool matches when any word is in its name or its description, and a tool with more of the words in its name comes first. `detail` is `names`, `summaries` (the default) or `full`, which adds the input schema and hints. `limit` is at most 50 results, or 10 at `full`. A larger value, or one below 1, is refused.

The search covers only tools that this connection can call. A tool that a token's settings, a write switch or the `/core` path leave out is never named. `find_tools` reads no collected data and no monitored server. Lite and Darling have the same tool.

A client reads its own tool list when it connects, and the service serves MCP over stateless HTTP, so it cannot tell a connected client that its list changed. After an upgrade, `find_tools` can name a tool that the client's list does not have, and a direct call of it fails as an unknown tool. Every `find_tools` answer that names tools, or finds none, carries a note that says so: a tool named here that the client cannot call needs the client to reconnect. On the `/lean` path, the one that serves `call_tool`, Darling's note adds that `call_tool` runs a read tool by its name without a reconnect. A tool that writes is not run there, so it still needs the client to reconnect.

Most tools accept optional `server_name` and `hours_back` parameters. If only one server is configured, `server_name` is auto-resolved. Every tool that takes `hours_back` also takes an optional `as_of` — an ISO-8601 UTC instant that moves the END of the window off "now", so a past incident is one call (`as_of` its end, `hours_back` its length) rather than a very wide window filtered by hand. The MCP server binds to `localhost` only and does not accept remote connections. (Darling adds windowed-trend and fleet-overview tools plus agent-driven write tools — Custom Views authoring, alert-settings and mute-rule tuning, and bulk add/remove servers — and supports an opt-in LAN endpoint — see [Darling/README.md](../Darling/README.md).)

### MCP network access (Darling)

Darling's MCP server listens on loopback, port 5152, by default. A `network` block under `mcp` in `darling.json` exposes it to other machines. That needs a `listen` address that is not loopback, a bearer token, and `allowFrom`, a list of allowed address ranges in CIDR form. With your own PostgreSQL outside a container, it also needs `postgres.mcpConnectionString`, set to a login other than the store owner's (the `mcp` role that `provision-roles.sql` creates), with the owner's user named in `postgres.connectionString` (`Username=...`) so the service can tell the two apart. The service connects with that login once before it binds the network, and keeps the listener on loopback if the login, or the login the session started as, is a superuser, a member of a role that is a superuser or has `BYPASSRLS`, a member of the database owner or the store owner role (the role that owns the `config` schema or any table in it, or the user that `postgres.connectionString` names), a member of `pg_read_all_data`, `pg_write_all_data`, `pg_read_server_files`, `pg_write_server_files` or `pg_execute_server_program` (the roles that read or write every table or the server's files), a login that can read the stored connection secrets (the `admin` role can, and so can any login with SELECT on a secret column of the `config` tables), a login with `REPLICATION`, or, before PostgreSQL 16, a login with `CREATEROLE`, or if the session runs as a different user than the login it connected with (for example a session switched at connect, or a connection pooler that maps the user name). The bundled store and the compose container need no such login. If any of these is missing or invalid, the listener stays loopback-only and the service logs a Critical line. The service runs this check once, at start, so a grant made after the start (for example `GRANT pg_read_all_data TO web`) is not seen until the next start. Do not set `DOTNET_RUNNING_IN_CONTAINER=true` outside a container, for example in an `Environment=` line of a systemd unit: the service then takes the container rules, which skip this check.

Without a `tls` block, the network listener is plain HTTP. A `tls` block under `mcp.network` (a PKCS#12 file, or a PEM certificate and key) makes it serve HTTPS, with TLS 1.2 or 1.3 only. If the certificate cannot be loaded, the listener stays loopback-only. The service raises a self-alert when that happens, and an "MCP TLS Certificate Expiring" alert 30 days before the certificate expires.

For the `tls` block shape, `mcp.network.hostName` and a TLS-terminating reverse proxy, see [the MCP endpoint on the network endpoints page](darling/network-endpoints.md#mcp-endpoint-assistant-over-the-lan).

```json
"mcp": {
  "enabled": true,
  "port": 5152,
  "network": {
    "listen": "192.168.1.205",
    "allowFrom": "192.168.1.0/24",
    "encryptedToken": "<output of --encrypt-password>"
  }
}
```

The rules are the same as for the web block (see [Reach it from a browser on another machine](darling/web-dashboard.md#reach-it-from-a-browser-on-another-machine)):

- The file is the authority, and the service reads it once at start.
- The exposure is fail-closed.
- The token is DPAPI at LocalMachine scope, so it must be produced on that box.

`--configure-network` generates and encrypts a token and prints the plaintext once. `--print-mcp-token` prints it again later, elevated and on the same box. A lost token does not cost you a new onboarding. Then, from an **elevated** PowerShell, run:

```powershell
Restart-Service 'PerformanceMonitor Darling'
& "C:\Program Files\PerformanceMonitorDarling\PerformanceMonitor.Darling.Service.exe" --configure-firewall
```

**Proof**, in the service log:

```
Starting MCP server on http://192.168.1.205:5152 (LAN-exposed to 192.168.1.0/24 behind a bearer token + in-app CIDR; loopback also bound) — enabled/port from the control plane (config.config_service); listen/allowFrom/token from darling.json mcp.network (file-only, restart-only)
```

Then set up the client. Point it at the LAN IP of the box and never at `localhost`. An off-box client that points at localhost is the most common cause of "MCP won't connect". It fails without an obvious error.

```powershell
claude mcp add --transport http --scope user sql-monitor-darling http://192.168.1.205:5152/ `
  --header "Authorization: Bearer <token>"
```

The command above puts the token on the command line in the same way, so the note under the Lite step applies to it too.

Two gates apply, in this order:

1. The bearer token. The host checks it in constant time, with no loopback exemption.
2. The CIDR check in the app, on the remote address. Loopback is always allowed.

A remote client with a bad or missing token gets a 401. A client from outside `allowFrom` is refused before any response.

Never expose this endpoint to the internet.

### When it says enabled and still will not connect

Both common failures leave the store flag at `true`, so "it says enabled" is not proof. Check in this order:

1. Is it bound to the LAN address or still to loopback? `Get-NetTCPConnection -State Listen | Where-Object LocalPort -eq 5152` must show the LAN IP of the box, not only `127.0.0.1` and `::1`. "Enabled but still loopback-bound" means that the service loaded `darling.json` before the `network` block existed. The enable toggle stops and starts the endpoint with the config that the service already loaded. It does not read the file again. Run `Restart-Service 'PerformanceMonitor Darling'`, then check again.
2. Does the firewall rule exist, on the right port? Run `Get-NetFirewallRule -DisplayName 'PerformanceMonitor Darling MCP (port 5152)'`. See the firewall item in [Things that will bite you](darling/install.md#things-that-will-bite-you).
3. Does the client point at the IP of the box, with the header? Do a fresh `initialize` and `tools/list`. Do not trust a cached tool list from a previous version.

The service logs rejected requests, so you can answer this from the service log. A 401 (bad or missing bearer), a 403 (outside `allowFrom`) or a 400 (Host-header guard) on either endpoint writes a line. The line names the gate that rejected the request and why:

```
MCP refused a request from 10.1.2.3 (HTTP 403): the source address allowlist (network.allowFrom) gate
rejected it — ... .
```

This answers "is my token wrong, or my CIDR wrong?" directly. You do not have to infer it from a status code on the client. The service writes at most one line per gate per source per 10 minutes. A folded line says how many further refusals it stands for. So a scanner that hits the port cannot flood the log, and you still see that it happened. If the budget for distinct sources fills, the line says it speaks for several sources. That is the signal that something scans the port.

If the block itself is bad, the service is loud, and it fails closed. A missing token or a bad CIDR list falls back to loopback-only. A token that is set but cannot be used stops that listener from starting:

```
MCP network exposure requested (mcp.network.listen is non-loopback) but no bearer token is set — refusing to expose; binding loopback-only. Set mcp.network.encryptedToken (via --encrypt-password) or mcp.network.token.
MCP network token (mcp.network.encryptedToken) could not be decrypted (...). MCP server not started. A token made on another machine or account cannot be read here. Run PerformanceMonitor.Darling.Service.exe --encrypt-password on this machine and put the new value in mcp.network.encryptedToken. On another OS, remove it and set mcp.network.token to an env: or file: reference.
MCP network token (mcp.network.token / mcp.network.encryptedToken) is shorter than 16 characters, and at least 16 are required for an exposed surface (...) — refusing to expose; binding loopback-only.
MCP bearer token (mcp.network.token / mcp.network.encryptedToken) is shorter than 16 characters, and at least 16 are required for an exposed surface (...) — the MCP write tools stay off.
MCP network exposure requested but mcp.network.allowFrom '...' is not a valid CIDR list or an entry's address family does not match mcp.network.listen — refusing to expose; binding loopback-only. Use one CIDR (e.g. 192.168.1.0/24) or several, separated by commas (e.g. 10.8.0.0/16,192.168.1.5/32): every entry in CIDR form (/32 for one address), with each IPv4 address written as four plain decimal numbers (no leading zeros) and no IPv6 zone index, and of the same family as listen (a :: listen takes IPv6 entries only). Host bits are masked (192.168.1.5/24 means 192.168.1.0/24).
The MCP server is set to listen on the network (mcp.network.listen is non-loopback) with your own PostgreSQL store, but postgres.mcpConnectionString is not set to a login other than the store owner: it is unset, or it logs in as the user postgres.connectionString uses, so network exposure is refused and it binds loopback-only. With your own PostgreSQL a network-facing surface needs its own least-privilege login. Set postgres.mcpConnectionString to the mcp role that provision-roles.sql creates (the script that ships with the install, described in docs/darling/linux.md), and make sure that login is not the owner's.
```

The MCP token must have at least 16 characters, and at least 6 of them must be different. In network mode, a token under that floor keeps MCP loopback-only, with the "shorter than 16 characters" line above that ends in "refusing to expose". With `mcp.allowWrites` on, a token under the floor leaves the write tools off, with the "shorter than 16 characters" line that ends in "the MCP write tools stay off". The investigation tools stay off under the floor too.

One address can send three wrong bearer tokens without delay. The fourth starts a wait of 2 seconds, and each further wrong token doubles the wait, up to 5 minutes. During the wait the host answers every request from that address with `429` and a `Retry-After` header. It compares no token during the wait, so a correct token is refused too.

A "could not be decrypted" line on a box that you copied `darling.json` onto is not a bug. See item 4 in [Things that will bite you](darling/install.md#things-that-will-bite-you).
