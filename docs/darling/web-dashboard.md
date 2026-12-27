# The Darling web dashboard

Audience: operators.

The web dashboard is a browser view of the fleet. The Darling service serves it. It is off by default. This page shows how to turn it on, what it shows, and how to reach it from another machine.

Install the service first. See [Install Darling](install.md).

## Why it is off

The dashboard reads the monitoring store. A sign-in that can edit also changes monitoring settings: the server list, alert routes, mute rules and custom alert rules. Once the dashboard is on, it needs a token on loopback too, and TLS is opt-in. So the dashboard is off by default. To turn it on, you set a token and run one command.

## Turn it on

First, give it a token. An enabled dashboard with no token does not start. The service log says so and names the settings. Add a `network` block with only a token to `web` in `darling.json`. Do not add `listen`, so the dashboard stays loopback-only. Then restart the service. On Windows, the block looks like this:

```json
"web": {
  "network": {
    "encryptedToken": "<output of --encrypt-password>"
  }
}
```

On Linux, the token is a `file:` reference. [The Linux page](linux.md#open-the-port-with-ufw) shows how to make the token file:

```json
"web": {
  "network": {
    "token": "file:/etc/darling/web_token"
  }
}
```

To make a token on Windows, use [the PowerShell one-liner on the network endpoints page](network-endpoints.md#mcp-endpoint-assistant-over-the-lan). Keep the token in `encryptedToken`. `web.network.token` also takes the token itself, an `env:NAME` or a `file:PATH`. The references are for the compose and Linux setups.

To serve local browsers with no token instead, set `"allowTokenlessLoopback": true` in the `web` block. The dashboard then serves reads only, and every start logs a line that says so.

Then turn the dashboard on. From an **elevated** PowerShell on the service host, run:

```powershell
cd "C:\Program Files\PerformanceMonitorDarling"
.\PerformanceMonitor.Darling.Service.exe --enable-web
```

Or tick **Enable web dashboard** in the Viewer's **Settings**. Both write the same control-plane flag. The running service applies the flag within one collection sweep, with no restart.

Both routes write the store, so the service must finish the [install](install.md) at least once. On a box where the store has no seed yet, the command refuses and tells you to start the service first. It does not fall back to an edit of the file.

**Proof:**

```
web dashboard endpoint ENABLED in the control-plane store (config.config_service.web_enabled = true).
The running service applies this LIVE within one collection sweep (the write self-bumps the reload beacon) — no restart needed.

Open the web dashboard at: http://localhost:5153/
It asks for the web token. Show it with: PerformanceMonitor.Darling.Service.exe --print-web-token (run elevated).
```

Then this line appears in the service log:

```
Starting web dashboard on http://localhost:5153 (loopback only) — enabled/port from the control plane (config.config_service)
```

## Look at it

On the service host, open `http://localhost:5153/`. The dashboard shows its sign-in page. Paste the token once, and the dashboard exchanges it for a session cookie. To print the token again, run `--print-web-token` elevated.

Only with `web.allowTokenlessLoopback` on does a loopback-only dashboard skip the sign-in. It then serves reads only. A change gets a 403 response and a message that names the token setting.

**Proof:** a sidebar titled **Darling Web**, a list of your servers under its links, and fleet cards in the main pane. The links are:

- **Fleet Overview**, **Availability Groups**, **FinOps**, **Fleet Sweeps**
- **Alert History**, **Investigations**, **Alert Rules**, **Admin**
- **Custom Views**, **Mute Rules**, **Known Patterns**
- **Manage Tags**, **Query Tags**, **Query Tag Usage**, **Job History**

The **Availability Groups** link stays hidden until the store holds AG data. The `#/ag` route works regardless.

To check from a script, sign in first. `/api/ping` is behind the same sign-in as every other `/api` route, on every listener of the dashboard, loopback included, unless `web.allowTokenlessLoopback` is on. A call with no session cookie answers HTTP 401 with `{"error":"session expired","login":"/"}`. A script signs in with a form POST of the token, in a field named `token`, to `/auth/login`, and then presents the session cookie it gets back. For a check that needs no sign-in, use the [health port](network-endpoints.md#the-health-port) (`/livez` and `/readyz`). It is off by default, and on Docker Compose it also needs a `ports:` entry for its port in `docker-compose.yml`.

On the service host, run this from an elevated PowerShell. It reads the token with `--print-web-token` and keeps the session cookie in `$session`:

```powershell
$token = (& "C:\Program Files\PerformanceMonitorDarling\PerformanceMonitor.Darling.Service.exe" --print-web-token).Trim()
$session = New-Object Microsoft.PowerShell.Commands.WebRequestSession
Invoke-WebRequest http://localhost:5153/auth/login -Method Post -Body @{ token = $token } -WebSession $session | Out-Null
Invoke-RestMethod http://localhost:5153/api/ping -WebSession $session
```

**Proof:** `status : ok`, and `collecting : True`.

`/api/ping` is the only health surface that does not read the store. For this reason it is the only one that can tell you the store is the problem. It reports the startup verdict of the collector, in four states:

| HTTP | `status` | What it means |
|---|---|---|
| 200 | `ok` | The collection loop started. |
| 200 | `starting` | The service is still bootstrapping and has not reached a verdict. This is normal for the first seconds of a start. |
| 503 | `degraded` | A startup step failed transiently and the service retries it. `step`, `attempt`, `attempts` and `detail` say which step and why. The state clears itself, or becomes `stopped`. If the service cannot read its settings from the store, `step` is `settings`. There is then no `attempts`, because the service tries until the read works. |
| 503 | `stopped` | A startup step failed terminally. Collection will not start until the service is restarted. `detail` carries the reason that the critical log line gives. |

For Kubernetes or another orchestrator's probes, use the [health port](network-endpoints.md#the-health-port): it needs no token.

Point an uptime check at this route and alert on the status code. In the two 503 states the service is up, the dashboard still answers, and the Windows service still reports **Running**, but nothing is collected. `Invoke-RestMethod` throws on a 503. That is the behavior you want from a scripted check. Catch the error and read `$_.ErrorDetails.Message` for the body.

## What it does and does not do

Read this section before you file a bug. The web dashboard connects to the store as its own least-privilege `web` role. Its `/api/read/*` surface comes from the MCP tool catalog, minus an explicit exclusion list. These exclusions matter to you:

- No plan analysis. The whole `analyze_query_plan`, `analyze_procedure_plan`, `analyze_query_store_plan` and `analyze_plan_xml` family is excluded. Use the [WPF viewer](viewer.md) for plans. It has the graphical plan viewer, the block-chain reconstruction and the deadlock-graph renderer.
- No `analyze_server`. That tool makes a live outbound connection to a monitored server, and the web host does not.
- No live "Current Active Queries" fetch, no actual-plan capture and no purge. Each of these is a `config_command` enqueue (see [Read-only versus read-write seats](viewer.md#read-only-versus-read-write-seats)). The web host has no route that queues them.

The web host also writes to the monitoring store. Everything below changes monitoring configuration or monitoring state. This page does not cover which seats can use each one.

- Custom Views: create, edit and delete, and preview one with `POST /api/compose/run`.
- Mute rules: add, edit, enable or disable, and delete. A rule can repeat on a schedule (#7040). Tick the days (none ticked is every day), then set a daily From and To time and a time zone, which starts as the browser's. Leave the times blank for a one-off rule. The list shows each rule's schedule and whether a window is open now. A message from the service about a bad schedule shows under the field it names.
- Alert rules: custom alert rules (add, edit, delete, validate and test), threshold overrides, environment profiles, and notification routes (add, edit and delete).
- Alert History: dismiss alerts.
- Servers: add a server and edit the connection of a server. The web host has no route that removes a server.
- Tags: server tags, query tags and query tag rules (create, edit, delete and assign).
- Known Patterns: add, edit and delete a known pattern.
- Run collectors now: queue one run of the collectors of a server, then read the result on the page.
- Investigations and agent actions: approve or reject investigation notes, undo or switch agent changes, and turn the agent actions of a server on or off.
- Proposals: approve a server action that an agent proposed (see [Proposals](#proposals)).
- Route approval: the route editor sets **Action approval** and **Single-person approval**.

### Proposals

The **Proposals** link in the top bar opens `#/proposals` ([#7109](https://github.com/erikdarlingdata/PerformanceMonitor/issues/7109)). It lists the server actions that agents proposed on a route that needs approval, newest first. `#/proposals?proposal=<id>` opens one proposal. That is the link in a proposal notice. The rules for approval are in [Level 3 server actions: approval](security.md#level-3-server-actions-approval).

A proposal shows its kind, server, target, binding, state, the agent's reason, the times, the first press and the outcome. The agent's reason is labelled as written by the agent. The statement follows `mcp.dataDetail`. A session that can press sees **First press: read the facts**. The press reads the facts again and shows them. The page then shows **Read the facts again** and **Confirm and run**.

The same person must make both presses. If the facts changed at either press, the proposal ends as `superseded`, nothing runs, and the page shows what changed.

A signed-in person presses as the enabled person that their sign-in maps to. That person needs an `approve` grant for that kind on that server. A seat that maps to nobody, such as the shared web token, presses as an administrator, and only on a route with single-person approval. A viewer-role sign-in presses only as the person it maps to. A session that cannot press reads the page and sees no buttons. The page says why when a press is not possible.

The Admin page, on the Notification Routes tab, also names each Level 3 route that nobody can approve. See [Nobody can approve this](security.md#level-3-server-actions-approval) for the test.

### The tabs of a server

The sidebar links are listed in [Look at it](#look-at-it). The per-server page has one of two tab sets. The engine that the store recorded for the server picks the set ([#2530](https://github.com/erikdarlingdata/PerformanceMonitor/issues/2530)).

- SQL Server, thirteen sub-tabs: Overview, Wait Stats, CPU, Memory, Blocking, File I/O, I/O Trends, Queries, Configuration, Config Changes, Activity, System Events, Collection Health.
- PostgreSQL, nine sub-tabs: Overview, Activity, Vacuum, Waits, I/O, Replication, Storage, Configuration, Timeline.
- A server whose engine the store has not recorded gets the SQL Server set.

The PostgreSQL Activity tab shows connections by state against the usable ceiling, and new sessions per minute. It shows who holds the connections: by state, database, user, application or client. It also lists how sessions ended in each database. The Viewer shows the same on the Connections sub-tab of its Activity tab.

The Timeline tab puts waits, CPU, server activity and checkpoints on one time axis, with the events of the server under them. Drag across the charts to list the top queries of that range.

The PostgreSQL set is smaller by design. It is where every `get_pg_*` read lives. The SQL Server tabs that it does not have (tempdb, Query Store, trace flags, plan cache, the `system_health` ring buffer) have no PostgreSQL analogue.

A NULL `engine_kind` means that no connect stamped the server. It is not a claim of either engine. Only a positive PostgreSQL claim moves a server off the default. A server that has never connected therefore shows SQL Server tabs until it does.

Vacuum is one tab, not three. An old xmin horizon starves vacuum. Starved vacuum falls behind on freezing, and freezing that falls behind ends in wraparound. Read separately, each looks survivable. Together they are one escalating story. Since #2540 that story is four panels. The first panel names the session that holds the horizon. The chain used to start one step after that session.

Storage is a separate tab from Vacuum. Table bloat is what the vacuum lag costs. A bloat panel in the middle of the three-panel causal sequence breaks the sequence. So the bloat panel sits beside index usage. Both panels answer one question: where the space went and whether it is earning its keep.

The Activity tab of a PostgreSQL server has a Capacity Forecast panel and a Database Growth panel. They show when disk, transaction IDs, MultiXacts, sequences and connections run out, and how fast each database grows. The fleet card of that server shows the soonest date as a Capacity tile. The Viewer shows the same two grids and the same tile.

### What is on the web and what is not

Most of what the viewer shows is also on the web. What is missing falls into the groups below.

#### Reads that exist but no web page shows

These are `get_database_scoped_config` and `get_store_metrics`. The table renderer cannot draw the `databases[].settings[]` shape of `get_database_scoped_config`. `get_store_metrics` is store-wide and has no per-server home.

`get_query_trend` was on that list until [#2520](https://github.com/erikdarlingdata/PerformanceMonitor/issues/2520). It was the only entry in this section that was missing UI and not a stated boundary. The read needs a `query_hash` and a `database_name`, and nothing on the web supplied either. The Top Queries table on the Queries tab now has a picker. The query that you pick gets a chart of its average CPU and average duration over the window, and a grid of its snapshots for each collection. The picker offers exactly the queries that the table shows. It indexes into the rows rendered directly above it and does not read a second, wider list.

#### Every PostgreSQL capture path is on both surfaces

[#2530](https://github.com/erikdarlingdata/PerformanceMonitor/issues/2530) landed the web tabs first and the WPF viewer second. The desktop set has the same names and the same grouping as the web set, so the two front ends do not teach one engine two shapes. The two differences are Configuration and Timeline, which only the web set has. The desktop panels are grids and not charts. The desktop Overview is the collection report for each collector: which collectors ran, when, with what result, and why one cannot run here. A PostgreSQL operator wants that answer first, and the web splits it across tiles.

The desktop set differs in two more ways:

- The database filter of a server is hidden at a PostgreSQL target. It drives the SQL Server database-scoped reads and nothing else. A filter that no view consults is worse than no filter.
- The Blocking panel prints its sampling denominator above the grid, whether or not the grid has rows. `pg_blocking` is a periodic sample, not an event log. So "two chains" means something different in a window of 60 captures than in a window of 4. An absent capture and a capture that found nothing are the same absence of rows in the stored edge list.

#### Some PostgreSQL capture paths are Amazon Aurora-only

Three collectors do not run on a self-hosted PostgreSQL target, so the panels they feed can be empty there. That is not a fault. On AWS, each gate follows what the connect probe finds, not configuration.

- `pg_wait_stats` feeds the Wait Events panel on the Waits tab. It reads `aurora_stat_system_waits()`, which core PostgreSQL does not have in any version. The read answers `not_collected` there. The answer names the server, the engine and the collector, and says that the gap is permanent. The Waits tab carries a note that says so before you click.
- `pg_cpu_utilization` feeds the Instance CPU panel. It reads AWS Performance Insights on Aurora and RDS, Azure Monitor on Azure, and Google Cloud Monitoring on Cloud SQL and AlloyDB. Azure needs the server's Azure resource id, and Google needs its Google resource name. Self-hosted PostgreSQL has no route to any of them. The panel is empty there and says so in its own words.
- `pg_wait_insights` also reads Performance Insights, by statement, and feeds Sampled Waits on Aurora (`get_pg_wait_sampling` says `source` is `performance_insights` when it answers from here). It is not a gap elsewhere, because Sampled Waits fills on every PostgreSQL target from the service sampler, and Wait Trend fills everywhere.

`get_pg_top_queries` is not Aurora-only. The `pg_statement_stats` collector reads `aurora_stat_statements()` on Aurora and the core `pg_stat_statements` function on every other PostgreSQL target, so Top Query Shapes fills wherever the `pg_stat_statements` extension is installed. Where it is not installed, the read answers with the `CREATE EXTENSION` step to run, not with a permanent gap. Aurora adds the I/O source split and per-statement peak memory, and those columns are blank on other targets. The WAL columns are filled wherever `pg_stat_statements` is 1.8 or later (PostgreSQL 13 and later). They are blank only on PostgreSQL 12 and older, or where an older extension version was kept through an upgrade. The Activity tab note says this.

The Waits tab is shown at stock PostgreSQL on purpose, although its Wait Events panel is not drawn there. This way the tab set does not change shape between two PostgreSQL servers in one fleet, and the Aurora capability is discoverable from a stock instance. The other half of Activity, the blocking panels, is collected at every PostgreSQL target, including standbys, where a recovery conflict is blocking that happens nowhere else.

#### Three PostgreSQL capture paths are writer-only

This gap needs a different response. On a read replica, `pg_autovacuum_stats`, `pg_index_usage_stats` and `pg_table_bloat_stats` do not run at all. The reason is truth, not availability. A replica keeps its own statistics. On a replica, an index that the workload of the primary scans a million times an hour reads as never scanned. These collectors gate off and do not collect a confidently wrong answer. The Overview grid says so for each collector. Ask the writer.

#### The bloat figure on the Storage tab is an estimate

The tab note, the panel note and the column heading all say so. The figure is arithmetic over the column-width statistics of PostgreSQL. It never reads the table, so hourly collection is affordable. Measured against `pgstattuple`, it was within about 2 percentage points where the statistics were current, and 81 percentage points out where they were not. Rows whose statistics cannot be trusted show a dash and not a number.

If most rows show a dash and the reason column says "no column statistics", the cause is a permissions gap and not a broken collector. `pg_stats` is filtered by SELECT privilege, and `pg_monitor` does not confer it. The monitoring role needs `pg_read_all_data` (PostgreSQL 14 and later) before this panel can say anything. The measured sizes and the dead-tuple percentage beside it are not affected, because they come from the counters of the server.

#### The Sessions panel on the Vacuum tab needs `pg_monitor`, and without it the panel fails quietly

PostgreSQL does not refuse the read. For every backend that the login does not own, it returns the row with all but six columns NULL. This was measured column by column on PostgreSQL 16.15. These columns survive: `pid`, `application_name`, the database, the user, `backend_xid` and `backend_xmin`. These columns come back NULL: `state`, `state_change`, `xact_start`, `query_start`, `backend_start`, `wait_event`, `backend_type`, `client_addr` and `query_id`. The statement text becomes an insufficient-privilege literal.

`backend_xmin` and `backend_xid` stay visible. So the horizon still reads as pinned, and nothing on the screen can say by what. On the same nine backends, the privileged role saw four sessions idle in transaction and the least-privileged role saw zero. The panel marks rows in that state as redacted and gives them no severity. It does not paint them healthy. Unlike the bloat panel, this panel needs no `pg_read_all_data`. Plain `pg_monitor` is enough.

#### A long `idle in transaction` on that panel is not always a problem

The panel tells you which kind you have. On a live instance, two of the four idle-in-transaction shapes pin nothing:

- A READ COMMITTED transaction that only read has already released its snapshot.
- A transaction whose `UPDATE` matched zero rows never got a transaction id.

Those rows show a horizon age of "pins nothing" and not a number. Terminating them reclaims no dead row. Read the horizon column, not the clock.

#### The engine of a target is explicit in the store

`/api/fleet` used to carry the SQL Server `engine_edition` and no discriminator for the target engine. A browser cannot tell a PostgreSQL target from a SQL Server one that way. A PostgreSQL target lands at `engine_edition` 0, and so does a SQL Server that has never connected. The store now records the target engine (`collect.servers.engine_kind`, schema v82). The card carries `engine_kind`, the derived `is_postgres` and `is_aurora` booleans, and `engine_description`. The server composes `engine_description`, the name of the engine in words, so no viewer owns a second copy of the vocabulary.

Both tab registries branch on it: `serverTabsFor(card)` on the web and `ViewerPostgresTabs` in the viewer. The header of a server in the viewer carries the same engine label. A server that the store makes no claim about gets no badge at all, and not a badge that reads "SQL Server". Its tabs are a default and not a finding.

One consequence: a SQL Server read that targets a PostgreSQL server now answers `not_collected` and names the engine ("...runs Aurora PostgreSQL, and the system_health_events collector is written for SQL Server only..."). It no longer answers `unavailable` with advice to check that collection is running. That applies to the reads that use the capability helper, which is not every read yet.

#### Desktop features that a web imitation would make worse

- There is no graphical plan viewer.
- There is no interactive query heatmap plot. The read ships as a bucketed table on the Queries tab, which gives the same answer without a canvas.
- The Blocking tab gives you the captured blocked-process-report XML as it is, and the deadlock-graph XML beside a drawn graph that you can click.
- The **Block chain** button on a Blocking row draws the lead-blocker tree that the Viewer draws.
- There are no period-compare grids.
- The per-query drill-down charts the same history as the window of the viewer, but it is not that window. It has no stored-plan download and no cached-plan fetch. It has none of the grid features of the desktop. Those are per-column filter popups, CSV export, Copy Repro Script, and right-click drill-down into a window of 30 minutes either side.

Custom Views are the saved dashboards and notebooks in `config.custom_views`. You create and edit them in the built-in composer. The write routes listed above are the reason that the loopback token exemption went away (see [Reach it from a browser on another machine](#reach-it-from-a-browser-on-another-machine)).

The `web` role has one more narrow grant: `config.database_state_expected`. It is behind the per-database state-override editor of the WPF viewer. No web route reaches it. The WPF editor gates itself on the same read-only probe (see [Read-only versus read-write seats](viewer.md#read-only-versus-read-write-seats)), which a `viewer`-role seat fails. So no surface currently uses this grant.

## Reach it from a browser on another machine

Add a `network` block to `web` in `darling.json`, or let `--configure-network` write it for the bundled store. With your own PostgreSQL outside a container, write the block by hand. Then set `postgres.webConnectionString` to the `web` login that `provision-roles.sql` creates (see [Opt-in Network Endpoints](network-endpoints.md#web-endpoint-browser-over-the-lan)):

```json
"web": {
  "enabled": true,
  "port": 5153,
  "network": {
    "listen": "192.168.1.205",
    "allowFrom": "192.168.1.0/24",
    "encryptedToken": "<output of --encrypt-password>"
  }
}
```

That block is the Windows form. On Linux, give the token as a `file:` reference. The `darling` user owns the token file and only that user can read it:

```json
"web": {
  "enabled": true,
  "port": 5153,
  "network": {
    "listen": "192.168.1.205",
    "allowFrom": "192.168.1.0/24",
    "token": "file:/etc/darling/web_token"
  }
}
```

```bash
sudo install -o darling -g darling -m 600 /dev/null /etc/darling/web_token
openssl rand -hex 24 | sudo tee /etc/darling/web_token > /dev/null
```

Open port 5153 with the host's firewall. For `ufw`, see [the Linux page](linux.md#open-the-port-with-ufw).

On Windows, `--configure-network` generates a 32-character token and prints the plaintext once. You can bring your own token instead. Encrypt it with `--encrypt-password`. A plaintext `"token"` works, and the service logs a warning about it.

You can print the token again. Losing the plaintext does not mean that you must regenerate it and onboard every client again. Run:

```powershell
& "C:\Program Files\PerformanceMonitorDarling\PerformanceMonitor.Darling.Service.exe" --print-web-token
```

Run it elevated, on the box that encrypted it. DPAPI is `LocalMachine`-scoped, so the blob opens only there. The command writes a live token to stdout, so treat that console the way you treat the token.

The service reads the `network` block once at start, and the file is its authority. After you edit the block, run this from an **elevated** PowerShell:

```powershell
Restart-Service 'PerformanceMonitor Darling'
& "C:\Program Files\PerformanceMonitorDarling\PerformanceMonitor.Darling.Service.exe" --configure-firewall
```

### How the sign-in works in a browser

Open `http://192.168.1.205:5153/` and paste the token into the login form. The form POSTs the token to `/auth/login`, in a form field named `token`. The host validates the token in constant time. It then sets a cookie named `darling_web_session` that is HMAC-signed, HttpOnly and SameSite=Strict, with a 12-hour lifetime. It redirects (302) to the page that you were opening.

A script can sign in the same way and keep the cookie. A good sign-in answers 302 and sets `darling_web_session`:

```bash
curl -c cookies.txt --data-urlencode "token=$WEB_TOKEN" http://127.0.0.1:5153/auth/login
```

Then send `-b cookies.txt` with each request. Over HTTPS, use the `https` address.

A token in the URL (`?token=`) is not accepted, so the token never lands in history or a `Referer`. Every later request carries the cookie. The signing key is per process, so a service restart logs everyone out. Present the token again. The host throttles repeated misses from one address (429 with `Retry-After`). A token shorter than 16 characters keeps the dashboard loopback-only at start.

Two gates apply, and the order matters:

1. CIDR, checked in the app on the remote address. An address outside `allowFrom` gets a 403 with an empty body, with or without a cookie. A remote address that the host cannot determine also fails closed to 403. Loopback skips this check. Without that exception, the browser of the operator gets a 403 from `127.0.0.1`.
2. Credential. A valid cookie passes. A valid token that the login form POSTs is exchanged for a cookie. Any other request gets the login form back as HTTP 200, not a 401.

> Loopback does not skip step 2. Once a `web.network` block exposes the dashboard, every request authenticates, including one from the box itself. It used to pass without a token, because the surface was read-only. That stopped being true when the Custom Views composer gained create, update and delete, and `/api/compose/run`. Then a local process can read the whole store and change views with no credential. That process is, for example, a scheduled task, code that an SSRF attack drives, or the session of another user. In exposed mode the token is the loopback guard.

**Proof:** the dashboard renders in the remote browser, and the address bar shows no `?token=`.

The exposure is fail-closed. Any of these sends the endpoint back to loopback: an unparseable `listen`, an invalid `allowFrom`, a missing token, or no `postgres.webConnectionString` that names a login other than the store owner's (your own PostgreSQL outside a container only, and `postgres.connectionString` must name its user: with none the service cannot tell the two logins apart), or a login the service finds is a superuser, a member of a role that is a superuser or has `BYPASSRLS`, a member of the database owner or the store owner role (the role that owns the `config` schema or any table in it, or the user that `postgres.connectionString` names), a member of `pg_read_all_data`, `pg_write_all_data`, `pg_read_server_files`, `pg_write_server_files` or `pg_execute_server_program` (the roles that read or write every table or the server's files), a login that can read the stored connection secrets (the `admin` role can, and so can any login with SELECT on a secret column of the `config` tables), a login with `REPLICATION`, or, before PostgreSQL 16, a login with `CREATEROLE` when it connects with it before binding the network (the check covers the login the session started as too), or a login whose session runs as a different user than the one it connected with (for example a session switched at connect, or a connection pooler that maps the user name), because the service cannot then tell what the dashboard really runs as. The service logs a critical line that says which one. The tokens (`token`, `encryptedToken` and `tokens`) still gate the loopback dashboard. The endpoint never half-exposes. With no token at all, the loopback dashboard does not start either (see [Turn it on](#turn-it-on)). The service runs this check once, at start, so a grant made after the start (for example `GRANT pg_read_all_data TO web`) is not seen until the next start. Do not set `DOTNET_RUNNING_IN_CONTAINER=true` outside a container, for example in an `Environment=` line of a systemd unit: the service then takes the container rules, which skip this check.

TLS is opt-in. Without it, the token and the cookie travel in clear on the segment. The CIDR bounds who can route to the port. It does not protect the wire. An exposed dashboard with no certificate says so at every start. Point `web.network.tls` at a PKCS#12 bundle or a PEM pair (`Darling/README.md` has the shape), or put a TLS-terminating reverse proxy in front of the port. The certificate applies to the LAN listener only, and loopback stays plain HTTP. A missing or expired certificate keeps the dashboard loopback-only and does not fall back to cleartext.

Over plain HTTP, a browser opens at most 6 connections to the dashboard. On a page with many panels, some reads wait for a free connection. With TLS, the browser uses HTTP/2, a protocol that sends many requests on one connection, so no read waits. For a browser on another machine, we recommend turning on TLS, because it removes that wait. The TLS and certificate steps are in [Web endpoint (browser over the LAN)](network-endpoints.md#web-endpoint-browser-over-the-lan). A browser on the same machine uses loopback, which stays plain HTTP by design, so TLS does not change its connections.

Never expose this dashboard to the internet.

#### Who you are signed in as

`GET /api/me` describes the calling session and nobody else. It answers `method` (`oidc`, `named_token`, `managed_group`, `shared_token` or `reads_only`), `seat` (`admin` or `read_only`) and `expires_at` (the time the session cookie ends, in UTC, or null when the request has no cookie). It adds `subject`, `display_name`, `granted_by` and `role_mapping` for an `oidc` sign-in, `token_name` for a named web token and `group_name` for a managed group. `role_mapping` is `true` when the OpenID Connect sign-in on this host has `adminRoles` or `viewerRoles` set, `false` when it has neither, and null when the session is not `oidc` (or the host has no OpenID Connect). A null `granted_by` does not mean there is no mapping: a sign-in the provider gave no `iss` or `sub` for carries no grant. Every other key is null, except `personal_tokens`: it is `true` when the service serves personal MCP tokens and the seat may use the page (an OpenID Connect sign-in, or a seat that can edit), and `false` otherwise. The account menu shows the My MCP tokens link from `personal_tokens`. The page shows the other keys for display only, and no route decides anything from them.

The sidebar shows the session as one line in its top block, and at 768 px and narrower in the top bar. The line is hidden while the sidebar is collapsed. Select it to open a panel with these rows: Name (for an `oidc` sign-in that sent one), Signed in as, Seat, Signed in with and Session ends. For an `oidc` sign-in the Seat row names the value that granted it, for example `admin (granted by dba-admins)`. That value is a group or a role, whichever `roleClaim` reads. `admin (no role mapping set)` appears only when `role_mapping` is `false`: OpenID Connect is on with no `adminRoles` or `viewerRoles`, so every signed-in user is an admin. With a mapping set and no grant to name, the row is the bare seat word. A shared-token session reads `shared token · admin`, or `shared token · read-only` when its token is under the length floor or a front door lowered it for a viewer; `method` is `shared_token` for any session that has a cookie, and `reads_only` only for a request with no cookie (tokenless loopback). Sign out appears only for a session that has a sign-in cookie. Escape closes the panel.

`/api/session` carries no name and no owner key, and on a store's dashboard a scoped reader can read `/api/me` as well (a front door refuses a scoped reader every `/api` path).

#### My MCP tokens

When the service serves [personal MCP tokens](configuration-mcp.md#personal-tokens), `/api/me` reports `personal_tokens: true` for a seat that may use the page, and the account menu links to **My MCP tokens** (`#/mcp-tokens`). On this page a person makes a token (a name, a lifetime and a role), sees the value once, and lists and revokes their own tokens. An admin seat can also list and revoke everyone's tokens, whatever method that admin signed in with.

| Seat | Can make | Can list and revoke |
|---|---|---|
| Read-only, signed in with OpenID Connect | `reader` tokens | Their own |
| Admin, signed in with OpenID Connect | Up to `mcp.personalTokens.adminRole` | Their own and everyone's |
| Admin, signed in with the shared token or a named web token with edit | None (403 `oidc_only`) | Everyone's (`?all=1`) and any token's revoke; its own list is empty |
| Any other seat | None | None: every route answers 403 |

The routes are `/api/mcp-tokens` and `/api/mcp-tokens/{id}/revoke`. They are not behind `web.allowAdminWrites`: a read-only OpenID Connect seat may POST exactly these two routes, with the same Host, SameSite and JSON checks as every other write. A front door answers `/api/mcp-tokens*` itself with 404 and never forwards it, and its `/api/me` reports `personal_tokens: false`.
