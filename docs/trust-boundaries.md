# Trust boundaries

Audience: security reviewers and operators.

Part of the [Performance Monitor documentation](../README.md#documentation).

This page names each place where Performance Monitor takes input from outside itself, says who can reach it, and says what check stands there. It also says what each check does not stop. The configuration pages say how to turn each surface on. This page says what you trust when you do.

The facts come from a read of the code on the `dev` branch on 2026-12-28. To report a gap, follow [SECURITY.md](../SECURITY.md).

## The surfaces

| Surface | Edition | Reached by | Default exposure | Credential |
|---|---|---|---|---|
| Monitored SQL Server or PostgreSQL | Lite, Darling | the collector, outbound | always on | the monitoring login |
| PgBouncer console and Patroni REST API | Darling | the collector, outbound | off | the addresses and login you set for the server |
| Lite MCP server | Lite | local processes | off | a bearer token in Windows Credential Manager |
| Darling MCP server | Darling | local processes, or the LAN when enabled | off | a bearer token, with named tokens and roles |
| Darling web dashboard | Darling | browsers on this machine, or the LAN when enabled | off | a token sign-in or OIDC, then a session cookie |
| Darling Viewer | Darling | the operator's desktop | always on | a PostgreSQL role of the store |
| PostgreSQL store | Darling | the service, the Viewer, the web and MCP hosts, alert sources | loopback or the LAN when enabled | one PostgreSQL role for each consumer |
| External alert source | Darling | an outside system, inbound to the store | off | its own store login |
| Slack bot | Darling | Slack, over Socket Mode | off | the bot token and the app token |
| Server actions | Darling | an approved proposal or a claimed agent action | off | the remediation login |
| Health port | Darling | probes | off | none |
| Metrics port | Darling | scrapers | off | a token |
| Alert destinations | Lite, Darling | the service, outbound | off | SMTP, webhook or Slack settings |

## Monitored servers

The collectors connect to your servers. Your servers never connect to the monitor. The login needs the grants on the [permissions page](permissions.md) and nothing more. Collection reads DMVs and catalog views.

Collection changes two things on a SQL Server. It creates the Extended Events sessions on the [Lite Extended Events page](lite-extended-events.md). It drops only its own sessions and the shared session that older versions used. When `blocked process threshold (s)` is 0, it sets the threshold to 5 with `sp_configure` and `RECONFIGURE`, which needs `ALTER SETTINGS`. Without that grant it logs the statement and skips the change. `RECONFIGURE` also applies any other pending `sp_configure` change on the instance.

The monitor copies some identifiers from a server into T-SQL that it sends back, such as a database name from `sys.databases`. Each one is wrapped in `QUOTENAME` or in brackets with `]` doubled. Every value, such as a session id or a filter, is a parameter. A database name that is itself a T-SQL fragment is therefore read as a name. PostgreSQL identifiers go through the same rule with double quotes.

SQL Server connections default to `Encrypt=Mandatory`. PostgreSQL connections default to `VerifyFull`. `trust_server_certificate` is a per-server choice that you make. The Darling dashboard refuses Windows authentication over an unverified certificate unless you set `allowWindowsAuthOverUnverifiedTls`. Patroni and PgBouncer answers are parsed as JSON and rows and stored. Nothing in them is run.

## Collected text can run in three places

Query text, object names, deadlock graphs, blocked-process reports and plan XML come from the monitored server. The monitor stores them and shows them. Three paths run collected text or act on a server, and each has its own gate.

Get Actual Plan runs the collected query text on the monitored server, under the monitoring login, with its side effects. Lite and the Darling Viewer show the text first and flag a statement that writes data or schema. Darling refuses the request unless it carries the digest of the text that the operator confirmed. The grants of the monitoring login bound what the statement can do.

Estimated PostgreSQL plans run `EXPLAIN (GENERIC_PLAN)` over collected statement text on a schedule. They are off for every server, run a separate login that you set and never the monitoring login, and plan only `SELECT` and `WITH` statements. The [configuration page](darling/configuration.md) has the setup.

Server actions run under a separate remediation login. On SQL Server they are a session kill, a plan guide, a recompile, a Query Store plan force and a plan cache eviction. On PostgreSQL the one action is ending a session. Each one needs an approval on the [security page](darling/security.md#level-3-server-actions-approval) or a claimed agent action. An action's object names are quoted on the server and its ids are typed parameters. Its database is set on the connection, not with a `USE`.

Everything else is shown and never run. The dashboard builds every page from text nodes and never from HTML strings. Its Content Security Policy allows scripts from itself only, with no inline scripts. Collected text becomes a link in one place, a markdown link in an investigation report. Only an `https://` or `http://` address is kept there. Plan and deadlock XML is parsed with Document Type Definitions refused wherever the parser is `XmlReader`.

The MCP tools answer from the store. No MCP tool runs SQL that an AI client wrote against a monitored server. The text in a tool answer is marked as data in the server instructions, and the tool descriptions repeat it.

## The web dashboard

The dashboard starts only with a token, on loopback too. `allowTokenlessLoopback` serves local browsers with no token, for reads only, and logs a line at every start.

There are four ways to sign in. The shared token is the edit seat. A named token has a role and an optional tag scope. An OIDC sign-in uses your identity provider. A group token is one that an administrator manages in the Viewer. The [web configuration page](darling/configuration-web.md) lists them.

The sign-in form is capped at 4 KB, checked for a same-site origin, and throttled per source before any token is compared. Every token compare is a SHA-256 digest compared in constant time, and every named token is compared on every attempt. A token in the address bar is never compared. The OIDC flow uses PKCE, with a random state and nonce in a signed transaction cookie. It checks the issuer, audience and expiry of the id token.

A successful sign-in sets a session cookie that is `HttpOnly`, `SameSite=Strict`, and `Secure` over TLS. Its value is an HMAC over the expiry and the subject. Every `/api` route, the default files and the static files are mapped behind the cookie check. The paths with no cookie are the sign-in legs, logout, and the front door's `/version`.

A read-only seat can send `GET`, `HEAD` and `OPTIONS`, and one `POST`, the custom view runner, which runs bound reads on the viewer role. A read-only seat that names a person can also `POST` a press on a server action proposal, and the press checks that person's grant. Such a seat can make and revoke its own personal MCP tokens of the `reader` role. Every other write is refused.

A scoped reader sees only servers under its tags. The service enforces the scope on each API request, not only in navigation. A server-specific read must name a permitted server, and a changed URL or request parameter cannot widen the grant.

Cross-site request forgery is stopped by the `Strict` cookie, by the `application/json` content type that writes require, and by `form-action 'self'` in the Content Security Policy.

## The MCP servers

Both MCP servers start only with a bearer token. Lite keeps its token in Windows Credential Manager and makes it at the first start. Darling reads its token from `mcp.network`. Both serve local clients with no token when you set the tokenless loopback option, with reads only. Darling throttles a wrong token per source. Lite answers a wrong token with 401 at once, with no delay, and logs one line per window.

Both check the `Host` header. In loopback mode only a loopback name passes, so a web page that points its own DNS name at `127.0.0.1` cannot reach them. In Darling's network mode the listen address and the one host name you wrote in the configuration pass too.

The write tools are not served unless `allowWrites` is on in Darling or `mcp_allow_writes` is on in Lite. A client that calls one gets "unknown tool", not a refusal. Server admin tools, which change which servers the service connects to, need `allowServerAdmin` as well.

The investigation tools and the agent action tools need `allowInvestigations`. An agent action also needs a live claim on the request, held by the agent whose named token makes the call. Its target server must equal the request's server.

A named token has the role `reader`, `operator` or `agent`. An unknown role is `reader`. A personal token that a person mints from the dashboard is `reader` unless an administrator allows `operator`. The three token tools are never served to an agent. `add_servers` over MCP refuses `env:` and `file:` password references, so a token holder cannot make the service read a file.

In Darling, `get_agent_permissions` and `get_agent_permission_changes` are reads behind no flag. Any token that can read can call them, and so can a tokenless loopback client. They show the names of the marked logins and users, their grants, and the databases, schemas and objects those grants name. A login's `sid` is shown too. They show no password. Marking an identity still needs `allowServerAdmin`.

In Lite, the same two reads, `list_agent_identities` and `suggest_agent_identities` are behind no flag. Marking and unmarking an identity over MCP needs `mcp_allow_writes`.

The web Agent Identities tab shows the same data to every seat that is not limited to server tags. A seat limited to server tags is refused.

`get_agent_activity` is a read behind no flag, so any token that can read and any tokenless loopback client can read the captured statements. The web tab refuses a seat limited to server tags.

The agent activity session on a monitored SQL Server records every batch, procedure call and error of severity 14 or higher of the marked logins. It records the full statement text, the database, the application name and the host name. The text can hold literal values, and the session files hold it before Darling's filter for sensitive statements runs. The monitoring login and anyone with CONTROL SERVER on the monitored server can read the files. So can an account that can read the instance's log folder. Anyone with ALTER ANY EVENT SESSION can stop the session, and the [Agent Activity Capture Stopped alert](darling/alerts-and-notifications.md) reports it.

Custom views and custom alert rules are JSON specifications, not SQL. Every source, measure, filter and dimension is resolved against the measure catalog, and every filter value is a bound parameter. A panel runs in a read-only transaction on the `web` or `mcp` role, under that role's statement timeout, and reaches only the `collect` tables.

## The store

The service owns the store as the `darling` superuser. Below it are four login roles, and the [security page](darling/security.md#security--least-privilege-roles) lists each role's grants. The `admin` role, the Viewer's default, reads every column, the secret columns included, and writes the `config` tables. The `viewer`, `web` and `mcp` roles cannot read the columns that hold a password, a token or a key. The `mcp` role can write a credential for a new server but never read one back.

Each login role is `NOSUPERUSER`, `NOCREATEROLE`, `NOCREATEDB`, `NOREPLICATION` and `NOBYPASSRLS`. On a managed or compose store, every start takes those attributes back off and revokes any role membership that someone granted since. A bring-your-own store gets its roles from a script that you run.

Every `SECURITY DEFINER` function pins its `search_path` and revokes `EXECUTE` from `PUBLIC`. It grants `EXECUTE` to the roles that call it and builds any dynamic SQL with `format` and `%I`. Several are granted to more than one role, so read the grants when you review who can call one.

An external alert source is an outside system with its own store login. That login can call one function, which queues an alert for delivery through your email, webhook and PagerDuty channels. It can read nothing of Darling's tables and call nothing else. It can read what every PostgreSQL login can, such as `pg_stat_activity`. The [alert sources page](darling/agents-and-alert-sources.md) has the grants.

## Secrets

| Secret | Where it lives | Who reads it |
|---|---|---|
| A monitored server's password in `darling.json` | `encryptedPassword`, a LocalMachine DPAPI blob, or an `env:` or `file:` reference | the service |
| A monitored server's password added in the Viewer or the dashboard | the store, sealed to the service's RSA-3072 password key | the service, for that server's connection |
| The password key | a file beside the data, created owner-only, refused if another user can read it | the service |
| Store role passwords (managed mode) | one DPAPI file per role beside the data directory | the service and the Viewer |
| Lite server passwords and the Lite MCP token | Windows Credential Manager | Lite, as the Windows user that runs it |
| Slack and webhook secrets, SMTP password | `darling.json` or the store, in the carved secret columns | the service, and the `admin` role in the Viewer's Settings window |

The CLI takes a password on standard input and never on a flag. Role provisioning sends SCRAM verifiers, not passwords. The log sanitizer redacts a value that matches a secret key or shape. The code review found no log call that carries a password, a token or a connection string. One verb prints a store password on purpose: `--print-viewer-connection`, for an operator at the console, with a warning on standard error.

## The Slack bot

The service connects out to Slack over Socket Mode. Slack never connects in. An envelope is dropped unless its team id, app id and author workspace match the ids learned at connect. The channel must also be one the service owns.

A press that approves or undoes an action needs a person mapped on the People page to that Slack identity. That person must hold the grant for the server, and the action takes two presses. The [Slack bot page](darling/slack-bot.md) has the rules.

## The health and metrics ports

The health port answers liveness and readiness with no token and no address list, and in a container it listens on every interface. With the front door on, the readiness answer carries the build, the commit and the start time. The metrics port needs a token and honours `allowFrom`. The [network endpoints page](darling/network-endpoints.md#the-health-port) says what each port never returns.

## Alert destinations

Webhook payloads are built with a JSON serializer. Template tokens are JSON-escaped and substituted in one pass, so a value cannot expand another token. A redirect is a failed delivery. The connect guard blocks link-local and cloud metadata addresses. Email recipients are validated as addresses, the subject rejects a line break, and email HTML encodes every field.

## Lite

Lite is a desktop app that runs as the Windows user who starts it. Its store, `monitor.duckdb`, lives under that user's local application data, so anyone who can read that user's files can read the collected data. Its MCP server binds to loopback only. A URL that a Lite page opens goes through `UseShellExecute` with an absolute URI, and no file path from collected data is ever launched.

## Releases and updates

Windows release builds are signed through SignPath. Lite and the Darling Viewer check for updates with Velopack against the GitHub releases of this repository over HTTPS. The CI workflows never run pull request code with a secret. Untrusted event data reaches a shell only through environment variables, and the `workflow_run` jobs check out the default branch or a release tag.

## Known limits

- Network mode with no `tls` block serves the dashboard and the MCP server over plain HTTP on the LAN. The service logs a warning at every start and nothing else stops it. The sign-in and the session cookie then cross the segment in clear.
- Get Actual Plan runs collected text under the monitoring login. The confirmation and the digest check stop a silent run, not a confirmed one, so a login with write grants can change data this way.
- The Lite MCP server does not slow down a wrong token. A local process can try tokens as fast as the server answers.
- The health port has no token. In a container it answers on every interface.
- Several parsers read deadlock, blocked-process and plan XML with `XElement.Parse`, which allows internal entity expansion up to the .NET limit of 10 million characters. Only the monitored server can send such a document, and the cost is a slow parse.
- A webhook destination can be a private address. The guard blocks only link-local and cloud metadata ranges, and only an operator can set a destination.
- SMTP with TLS off and a webhook over `http://` are allowed with a warning.
- The remediation login resolves a `file:` or `env:` password reference from the store row without the allow list that the main secret path applies. MCP and the dashboard refuse to write such a reference, so only `darling.json` or the store owner can plant one.
