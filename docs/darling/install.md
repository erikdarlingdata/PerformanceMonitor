# Install Darling

Audience: operators.

This page takes you from a downloaded zip to a service that collects data. It is for anyone who installs Darling on Windows. You need a Windows box, a SQL Server that you are allowed to monitor, and a Darling build. You do not need to have run Darling before.

The service fills one store. Three surfaces read that store, and each has its own page:

| Surface | What it is | Page |
|---|---|---|
| WPF viewer | The desktop app. It shows plans, blocking chains, deadlock graphs and live active queries | [The WPF viewer](viewer.md) |
| Web dashboard | A browser view of the fleet, served by the service itself. It is off by default | [The web dashboard](web-dashboard.md) |
| MCP | The endpoint that an LLM client talks to. It is off by default | [MCP server](../mcp-server.md#darling) |

Everyone does the steps on this page. The three surface pages are independent of each other, so read only the one that you need.

This page is the procedure. [`Darling/README.md`](../../Darling/README.md) is the reference. It lists every config field, every permission and every operational setting, in more detail than belongs here. When you need to know what a setting means, this page links there. When you need to know what to type, it is here.

Every step ends with a proof point. A proof point is a log line, an HTTP response or something on the screen that tells you the step worked. If a proof point does not appear, stop at that step. The next step will not fix it.

## Two facts that explain most of the surprises

### `darling.json` is only a seed

On first start, the service copies most of `darling.json` into control-plane tables in its own store. From then on, the service reads its live configuration from the store. Edits that you make to the file for those sections are ignored.

This catches people most on the MCP and web blocks. The two halves of one JSON object have different owners:

| Setting | Authority | Changed with |
|---|---|---|
| `mcp.enabled`, `mcp.port` | the store (`config.config_service.mcp_enabled` and `mcp_port`) | `--enable-mcp` or `--disable-mcp`, or the Viewer's Settings. The change is live, with no restart |
| `web.enabled`, `web.port` | the store (`config.config_service.web_enabled` and `web_port`) | `--enable-web` or `--disable-web`, or the Viewer's Settings. The change is live, with no restart |
| `mcp.network` and `web.network` (`listen`, `allowFrom`, `encryptedToken`) | the file, always. No store equivalent exists | editing `darling.json`, then restarting the service |
| `postgres.*` (including `postgres.network`) | the file, always | editing `darling.json`, then restarting the service |
| SQL-auth secrets (`encryptedPassword`) | the file, always. The service never writes them to the store | editing `darling.json` |
| `servers` | seeded once, then the store | the Viewer's Add Server, the `add_servers` MCP tool, or `--add-server`. A registered server is changed with the Viewer's Manage Servers, the `edit_server` MCP tool or `--edit-server` |

For example, if you change `mcp.port` in the Viewer, that changes where MCP binds. A different `mcp.port` in the file does not override it. When the two disagree, the service says so once per start, and the message names both sides:

> `MCP configuration disagrees across the two planes and the CONTROL PLANE WINS: port is 5152 in darling.json
> (mcp.port) but 5199 in config.config_service.mcp_port. After the first run darling.json's
> mcp.enabled/mcp.port are only the SEED — change them with --enable-mcp/--disable-mcp or the Viewer's
> Settings, or the file values will keep being ignored. The mcp.network block is the OPPOSITE: file-only,
> restart-only, no store equivalent — the control plane cannot change where this endpoint binds or what token
> it requires.`

### `darling.json` is JSONC, not JSON

The file contains `//` comments. The shipped sample has more than 200 of them, and they are the documentation of the fields. Edit the file as text, in Notepad or VS Code.

PowerShell's `ConvertFrom-Json` fails on this file. Some parsers accept comments. Even then, a `ConvertFrom-Json | ConvertTo-Json` round trip silently strips every comment and leaves the next person with an undocumented file. There is no supported way to edit the file from a program. One tool rewrites the file: `--configure-network`. It keeps the comments on purpose, and it takes a timestamped `.bak-` copy first.

## Step 1: Prerequisites

- Windows on the service host. The bundled store, the DPAPI credential protection and the Windows-service lifetime are all Windows-only. A Linux path exists, but it is a different procedure: [Install Darling on Linux with systemd](linux.md), [Run on Linux](../darling-quick-start.md#run-on-linux-docker-compose-or-systemd-1804) for Docker Compose, or [Run Darling on Kubernetes](kubernetes.md) for the Helm chart. The commands on this page are the Windows form, and [Service verbs on Linux](linux.md#service-verbs-on-linux) gives the Linux form of each. The WPF viewer is Windows either way.
- No .NET runtime to install. The service and the viewer in the zip carry their own .NET runtime, so they are self-contained. A stock Windows Server needs nothing installed first. Runtime updates arrive with each Darling release.
- A monitored SQL Server and a login on it. The server can be SQL Server 2016 SP2 to 2025 (2017 needs CU3 or later), Azure SQL MI, AWS RDS, Google Cloud SQL or Azure SQL DB. The login needs `VIEW SERVER STATE` and the rest of the [monitoring grants](monitored-servers.md#permissions-on-monitored-servers).
- Nothing else. In the shipped default (`postgres.managed = true`), the service runs its own bundled PostgreSQL 18 and TimescaleDB. You do not provision a database.

## Step 2: Download and verify

The release also has `PerformanceMonitorDarling-<version>.msi`. To install with the MSI instead of the zip, read [Installing with the MSI](#installing-with-the-msi) and skip to step 7.

Take `PerformanceMonitorDarling-<version>.zip` and `SHA256SUMS.txt` from the release (or the nightly) that you were pointed at, into a new, empty folder. Every release names its checksum file `SHA256SUMS.txt`, so a download into the folder of an earlier release replaces that release's file. Check the hash before you extract anything. Work from an **elevated** PowerShell in the folder that you downloaded to. The next step extracts into Program Files, and only administrators can write there.

```powershell
$zip = 'PerformanceMonitorDarling-<version>.zip'    # the file you downloaded
(Get-FileHash -Path $zip -Algorithm SHA256).Hash.ToLower()
Select-String -Path .\SHA256SUMS.txt -SimpleMatch -Pattern $zip
```

**Proof:** the two hex strings match. `SHA256SUMS.txt` ends its lines with LF on purpose, so `shasum -c` works on macOS and Linux too.

## Step 3: Extract to a machine-scoped path

```powershell
Expand-Archive -Path $zip -DestinationPath "C:\Program Files\PerformanceMonitorDarling"
```

`C:\Program Files\PerformanceMonitorDarling` is the documented location, and we recommend that you use it. Do not use any of these locations:

- A folder made directly under `C:\`. Ordinary users can write to such a folder, so `install-darling.ps1` refuses it ([#4043](https://github.com/erikdarlingdata/PerformanceMonitor/issues/4043)).
- Your Desktop or Downloads.
- Anywhere under `C:\Users\`.
- A UNC path or a mapped drive.

The service runs as the unprivileged virtual account `NT SERVICE\PerformanceMonitor Darling`. That account is not you and not an administrator. A user profile grants access to nobody else. If you install there, the service installs cleanly and then cannot read its own program files. For this reason `install-darling.ps1` refuses a fresh install in those locations. The [full explanation is in the reference](#the-install-location-has-to-be-machine-scoped).

**Proof:** the folder contains `PerformanceMonitor.Darling.Service.exe`, `darling.sample.json`, `install-darling.ps1`, `darling-install-common.ps1`, `pg-runtime.zip`, `wwwroot\`, and a `viewer\` subfolder that holds `PerformanceMonitor.Darling.Viewer.exe`. That is the whole product. The viewer is not a separate download.

## Step 4: Write `darling.json`

This step is optional. If you skip it, step 6 writes a minimal `darling.json` with an empty `servers` list, and you add the first server in the Viewer. Do this step to name servers in the file before the first start.

Stay elevated, so that Notepad can save into Program Files:

```powershell
Copy-Item "C:\Program Files\PerformanceMonitorDarling\darling.sample.json" "C:\Program Files\PerformanceMonitorDarling\darling.json"
notepad "C:\Program Files\PerformanceMonitorDarling\darling.json"
```

You can leave `servers` as an empty list and add the first server in the Viewer. To name a server in the file, add one entry. Everything else in the sample has a working default:

```json
{
  "postgres": {
    "managed": true,
    "port": 5641
  },
  "servers": [
    {
      "name": "SQL2022",
      "host": "SQL2022",
      "auth": "integrated",
      "excludedDatabases": []
    }
  ]
}
```

`"auth": "integrated"` connects as the account that the service runs under. The default virtual account reaches remote servers as the machine account `DOMAIN\<host>$`. For integrated auth against a remote server, you usually want to [run the service as a domain account or gMSA](#run-the-service-as-a-domain-account-or-gmsa) instead.

For SQL auth, set `"auth": "sql"`, a `"username"` and an `"encryptedPassword"`. To make the encrypted password, run:

```powershell
cd "C:\Program Files\PerformanceMonitorDarling"
.\PerformanceMonitor.Darling.Service.exe --encrypt-password
```

The command prints `Password: ` and waits. Type the password and press Enter. It prints one line of base64 that starts with `AQAAA`. Paste that line into `"encryptedPassword"`.

`--encrypt-password` is quiet when a script drives it. The `Password: ` prompt goes to stderr only when stdin is a console. The "Paste the line above" hint goes to stderr only when stdout is a console. If you pipe the password in and capture the output, a successful run writes nothing to stderr and one line of base64 to stdout. It then works under `$ErrorActionPreference = 'Stop'` with no workaround:

```powershell
$ErrorActionPreference = 'Stop'
$blob = Read-Host -Prompt 'password' |
    & "C:\Program Files\PerformanceMonitorDarling\PerformanceMonitor.Darling.Service.exe" --encrypt-password
```

A failure still writes its error line to stderr and exits with code 1. The guidance for a console that gave it no input goes to stdout.

Older builds wrote the prompt and the hint to stderr unconditionally. That stopped a `'Stop'` script and echoed the piped-in password in the error text. On one of those builds, wrap the call with `$ErrorActionPreference = 'Continue'` and add `2>$null`.

The blob is DPAPI at LocalMachine scope with a fixed entropy string. It decrypts only on the machine that produced it. Run `--encrypt-password` on the service host. If you ever move `darling.json` to a different box, run it again there. The same rule applies to the MCP and web tokens (see [the web dashboard](web-dashboard.md) and [MCP](../mcp-server.md#darling)). Do not copy a `darling.json` between machines and expect its secrets to survive.

## Step 5: Pre-flight

```powershell
cd "C:\Program Files\PerformanceMonitorDarling"
.\PerformanceMonitor.Darling.Service.exe --test-connection
```

This command validates the file and then connects to every configured server. It exits with code `0` only when the config is valid and every server is reachable, so you can use it as a gate.

**Proof:**

```
Validating connectivity to <count> server(s)...
  [PASS] SQL2022: SQL major version <major>, <edition> Edition (64-bit), msdb access: yes
All servers reachable.
```

`msdb access: NO (failed-job alerts unavailable)` is also a `[PASS]`. It means that the login cannot read `msdb.dbo.sysjobs`, so the service skips failed-job alerts. That is expected for a minimal monitoring login. If you want those alerts, add the direct msdb `SELECT` grants from the permissions section.

A `Configuration is invalid:` block lists literal problems for each field. Fix them and run the command again.

This command connects as you, the console user, and not as the service account. For `"auth": "integrated"` servers, a `[PASS]` proves reachability and a well-formed config. The grants that matter at runtime belong to the service account. The per-server connect lines in step 7 are the real proof.

A server whose SQL password is saved in the store (added in the web dashboard, through MCP or in the Viewer) is opened with the password key file, which the command reads itself. Run the command from an elevated prompt (an Administrator prompt on Windows, or as root or the service's own account on Linux). From a console that cannot read the key, that server's line says the command could not read the password key, and the command exits with code `1`. `--drop-xe-sessions` reads the key the same way.

## Step 6: Install the service

The easy way is to double-click `Install-Darling.cmd` in the install folder. It asks Windows for administrator rights and runs the script with the execution policy bypassed for that one run only. The policy of your machine does not change, and there is nothing to unblock. Any arguments pass through (`Install-Darling.cmd -Network`).

Or, from a PowerShell in the install folder, run the script. If the shell is not elevated, the script offers to restart itself elevated.

```powershell
cd "C:\Program Files\PerformanceMonitorDarling"
.\install-darling.ps1
```

The script does these things:

- It checks the install location and runs the pre-flight again.
- It registers the Event Log source.
- It creates the service `PerformanceMonitor Darling` under the virtual account.
- It reconciles the firewall rules and starts the service.
- It creates **Darling Viewer** shortcuts on the Desktop and in the Start Menu.

`.\uninstall-darling.ps1` reverses the install. It leaves your store, your config and the `PerformanceMonitor Darling Operators` group alone unless you pass `-PurgeData`. With `-PurgeData` it also removes that group, but only when the install made it.

These switches change what the script does:

| Switch | Effect |
|---|---|
| `-SkipPreflight` | Skips the `--test-connection` check that the script runs first. |
| `-NoShortcuts` | Does not create the **Darling Viewer** shortcuts. |
| `-AddOperator <account>` | At the end of the install, adds that account (`DOMAIN\user`, or a local user's name) to the `PerformanceMonitor Darling Operators` group without asking. Use it for a scripted install. You cannot combine it with `-NoOperatorPrompt`. |
| `-NoOperatorPrompt` | Never asks whether to add the signed-in account to that group. |
| `-WebDashboard` | When the script writes the minimal `darling.json`, turns the web dashboard on and writes a web token. It does nothing when `darling.json` already exists. To show the token, run `PerformanceMonitor.Darling.Service.exe --print-web-token` from an elevated PowerShell. |

To set up the LAN endpoints in the same pass, use `.\install-darling.ps1 -Network`. It runs the guided wizard at the end. You can also do this later (see [the web dashboard](web-dashboard.md) and [MCP](../mcp-server.md#darling)).

## Step 7: Wait about two minutes

The first start does real work. The service unpacks `pg-runtime.zip`, runs `initdb`, migrates the store, provisions the least-privilege roles, and completes a first collection cycle. The installer waits for this, for up to 7 minutes. It shows each step as the service logs it. It ends with `Service is ready` and the next steps for this install: open the Viewer, add the first server, and the web address if the dashboard is on. If the service logs a startup failure, stops, or is not ready in time, the installer prints the log lines that explain it. It then exits with an error.

The install has not hung. Do not kill it. The internal `initdb` timeout alone is 180 seconds. To watch the log yourself, run:

```powershell
Get-Content "$env:ProgramData\PerformanceMonitorDarling\logs\darling-service_$(Get-Date -Format yyyyMMdd).log" -Wait -Tail 40
```

On Linux the file log is `/usr/share/PerformanceMonitorDarling/logs/darling-service_yyyyMMdd.log`. See [Logs](linux.md#logs) on the Linux page.

**Proof:** these lines, in this order:

```
Loaded configuration from C:\Program Files\PerformanceMonitorDarling\darling.json: <count> server(s)
Extracting the bundled Postgres runtime from ...\pg-runtime.zip (first run)
Initializing managed Postgres cluster in C:\ProgramData\PerformanceMonitorDarling\pg (first run)
Managed Postgres cluster initialized (scram-sha-256, data checksums, UTF8/C locale)
Managed Postgres started
Creating the 'darling' database
Postgres store ready (schema v<version>, <count> migration(s) applied)
Least-privilege roles ready (admin: ...; viewer: ...; web: ...; mcp: ...)
TimescaleDB detected — hypertables, chunk-based retention, and compression enabled
TimescaleDB: <n>/<n> collector table(s) are hypertables
PerformanceMonitor Darling collection loop started
[SQL2022] Connected (major <major>, engine <engine type>, edition <edition>, server_id <id>)
```

`PerformanceMonitor Darling collection loop started` means ready. One `Connected` line for each server means that the service reached it. The per-collector `=> N rows (sql:Nms, pg:Nms)` lines are written at `Debug`, which the default log level does not write (see [Logs](operations.md#logs)). To see that the collectors run, open the Viewer's Collection Health tab, or read `collect.collection_log` with the check in [Watching the service from outside](operations.md#watching-the-service-from-outside). On the hypertable line, both numbers must be equal. A converted count below the total means that a table stayed plain, and the line above it names which table.

These are the lines of the managed store. On a store that you bring (`postgres.managed` off), the lines about the bundled runtime, the cluster, `Managed Postgres started`, `Creating the 'darling' database` and `Least-privilege roles ready` do not appear. [Step 9 of the Linux page](linux.md#step-9-proof-that-it-collects) lists the lines for that shape.

The store folder this start makes is written all the time. If antivirus real-time scanning runs on this machine, see [Antivirus on the collection server](managed-postgresql.md#antivirus-on-the-collection-server) for the folders to exclude and how to check first that the scanner is the cost.

Two things look wrong on a first start and are not:

- One-time `discarding and regenerating` warnings about the role `.dpapi` credential files. A role password can be asserted again, so the service does that. The ownership check is working.
- A collector that reports `YIELDED`. A short lock-timeout guard (one to five seconds) fired on a busy target. The guard stops Darling from becoming the problem that it monitors.

If the service idles instead, the message is literal and named: `Cannot load configuration`, `Configuration problem: <field>`, or `Cannot reach or migrate the Postgres store`. See [Troubleshooting](troubleshooting.md).

When the service collects, go to the page for the surface that you need: [the WPF viewer](viewer.md), [the web dashboard](web-dashboard.md) or [MCP](../mcp-server.md#darling).

## Things that will bite you

Each of these has cost somebody real time.

1. `darling.json` is JSONC. `ConvertFrom-Json` fails on it, and a round trip strips the comments that document it. Edit it as text. (See [JSONC](#darlingjson-is-jsonc-not-json).)
2. The first start takes about two minutes and looks like a hang. The service unpacks PostgreSQL and runs `initdb`. Do not kill it. (See [Step 7](#step-7-wait-about-two-minutes).)
3. Older builds of `--encrypt-password` prompt on stderr. That is a terminating error under `$ErrorActionPreference = 'Stop'`, and PowerShell then echoes the source line, which leaks a piped-in password. Current builds stay quiet when stdin or stdout is redirected. (See [Step 4](#step-4-write-darlingjson).)
4. Every DPAPI blob is LocalMachine-scoped. This covers SQL passwords, the MCP token and the web token. They decrypt only on the machine that encrypted them. If you copy `darling.json` to another box, you get a file that cannot be decrypted, not a portable config.
5. A remote viewer seat is read-only by default. `postgres.network.role` defaults to `"viewer"`, and the local `connectAs` defaults to `"admin"`. A read-only seat cannot `INSERT` into `config_command` in the monitoring store. That is not a write to your SQL Server. The probe fails safe, so a store that answers oddly also reads as read-only. (See [Read-only versus read-write seats](viewer.md#read-only-versus-read-write-seats).)
6. `enabled` and `port` for `mcp` and `web` belong to the store. The `network` block belongs to the file and needs a restart. A port that you change in the Viewer changes where the endpoint binds, and the file cannot override it. A change to the `network` block in the file does nothing until you restart the service. (See [`darling.json` is only a seed](#darlingjson-is-only-a-seed).)
7. The name of the firewall rule includes its port. If you change a port, the rule does not move. The change creates a different rule and leaves the old one as an inbound allow with nothing behind it. Run `--configure-firewall` elevated after any port change. It sweeps `PerformanceMonitor Darling <surface> (port *)`, so the stale rule goes away.

   One narrow window remains on an upgrade of a box whose port you moved in the Viewer. The first `--configure-firewall` of the installer runs before the service starts, while the managed store (a child of the service) is down. The command then falls back to the seed port in `darling.json`. It says so and does not fall back silently. Since #2436, the installer runs the command again after the service is up, which normally closes the window.

   If the store still cannot answer within the ten-second budget of the command, the start-up check of the running service logs the exact command to fix it. Fresh installs are not affected, because there the file is the future answer of the control plane.
8. `--configure-firewall`, `--enable-*` and `--disable-*` need an elevated shell. The service account cannot create firewall rules, by design. If you run unelevated, the store toggle still succeeds and the rule does not change. The command prints the exact elevated command for you to run by hand.
9. An off-box MCP client that points at `localhost` fails quietly. Use the LAN IP of the box. (See [When it says enabled and still will not connect](../mcp-server.md#when-it-says-enabled-and-still-will-not-connect).)
10. The web dashboard asks for its token on loopback too. A loopback-only dashboard needs the token like an exposed one. The browser on the service host signs in with it. Only `web.allowTokenlessLoopback` serves it with no token, and then for reads only. (See [Reach it from a browser on another machine](web-dashboard.md#reach-it-from-a-browser-on-another-machine).)
11. `Warning` means three different things, and you must look at the card to tell which. `ClassifyBand` returns `Warning` for any of these:
    - A metric at warning severity (CPU, blocking, deadlocks, memory, threads). This is a real condition on the server.
    - A server that still waits for its first collection.
    - A stale collection. The viewer re-uses its collector-errors flag to carry staleness.

    Only the first is an incident. On a fresh install the second is normal for every server at once. At fleet scale the third is routine. So an opening screen of amber is usually not an incident, but do not turn that into a habit of ignoring it. Hover over the status word. Since #2429 the tooltip names the reason. The service builds it from the same metric rows that the card shows below, so it cannot disagree with them.
12. The Recommendations tab is empty for the first day. Analysis runs every 30 minutes for each server. It starts only when the store holds 24 hours of history for that server. A fresh install has no findings yet.

## Known gaps

These gaps are known and current. They are not bugs. Read this list so that you do not file them twice.

- TLS is opt-in on the MCP and the web endpoint (`mcp.network.tls`, `web.network.tls`). Without it, the token travels in clear on the segment. The other control is a TLS-terminating reverse proxy. Both are opt-ins for a trusted LAN.
- The viewer has no client-side secret store. The `darling.json` of a remote seat holds the store role password in cleartext. Set an ACL on it. This is fine for the read-only `viewer` role, the login for remote seats. Think about it for `admin`.
- The web dashboard has no plan analysis and no live-server actions. That is the job of the WPF viewer. The page set of the dashboard is a deliberate subset of the page set of the viewer.
- `network` blocks need a service restart. There is no hot reload for exposure. The service says so at startup and names the block that it loaded. So a config edit that appears to do nothing is at least explained.
- PostgreSQL monitored targets collect, and you can read them on both UIs. Plan capture is available for them. Alerts for them cover less than for SQL Server. See [What it does not do yet](postgresql-targets.md#what-it-does-not-do-yet).
- The Darling viewer charts four PostgreSQL trends and shows PostgreSQL deadlock graphs. The other PostgreSQL panels are tables over the window. There is no PostgreSQL equivalent of the correlated timeline lanes on the SQL Server Overview. You cannot click through from a blocking root to the sessions behind it.

If you hit a problem that this list and [Troubleshooting](troubleshooting.md) do not cover, please report it. Include the service log lines around the failure.

## Install reference

This part of the page is the detail behind the steps above. It moved here from the Darling operator guide. The Linux install is in [Install Darling on Linux with systemd](linux.md) and, for Docker Compose, in [the Darling quick start](../darling-quick-start.md#run-on-linux-docker-compose-or-systemd).

### Prerequisites

- **A store host sized for your estate.** The [store sizing guide](../darling-store-sizing.md) gives the disk, RAM and vCPUs by server count, from the stores we measured.
- **Windows** for the viewer (WPF) and for a Windows-service host (Windows-service lifetime, DPAPI password protection). A Linux host also runs the service: see [Run on Linux](../darling-quick-start.md#run-on-linux-docker-compose-or-systemd-1804). Monitored servers can be SQL Server 2016 SP2–2025 (2017 needs CU3 or later), Azure SQL Managed Instance, AWS RDS for SQL Server, or Azure SQL Database.
- **A PostgreSQL store — bundled or your own.** In managed mode (the shipped default, see [Managed Bundled PostgreSQL](managed-postgresql.md#managed-bundled-postgresql)) the service runs its own bundled PostgreSQL 18 + TimescaleDB and no database provisioning is needed. To bring your own instead, the minimum is PostgreSQL 16, and the service is developed and validated against PostgreSQL 18. The store needs a database and a login the service can create tables in. [Set up the store](linux.md#step-3-set-up-the-store) on the Linux page has the commands, the settings and the rights that the login needs. If that store has TimescaleDB, size its background workers before you rely on compression. The stock PostgreSQL defaults cannot run the policies (see [Background workers](operations.md#background-workers-sizing-an-unmanaged-store-and-what-happens-if-you-dont)). On SSD-backed storage, also set `random_page_cost = 1.1` (the managed store does): with the default of 4 the planner prices a BRIN index's heap reads as random I/O and can pick a sequential scan over the index for windows of 12 hours or more. The BRIN index on the per-interval Query Store table is skipped below PostgreSQL 16, because HOT updates past a BRIN index need PostgreSQL 16 or newer.
  - **PostgreSQL 19 as the store.** TimescaleDB has no release for PostgreSQL 19 yet. A store on PostgreSQL 19 runs in plain PostgreSQL mode until it does. That means no hypertables and no chunk retention. The service logs `extension "timescaledb" is not available`, and collection works. The managed store stays on PostgreSQL 18.
  - **Upgrading your own store to PostgreSQL 19.** PostgreSQL 19 makes full text search and pg_trgm use the locale provider of the database. If your store uses an ICU or builtin locale, rebuild its trigram indexes after `pg_upgrade`. They are `collect.ix_query_text_dim_trgm` and `collect.ix_query_store_text_server_trgm`, and a store has them only when the query text search indexes are turned on. `REINDEX INDEX CONCURRENTLY` rebuilds each one without blocking collection. The managed store uses the C locale, so this does not apply to it.
- **TimescaleDB is optional and auto-adopted.** If the extension is installed (or pre-created by an administrator) in the store database, the service detects it at startup and automatically converts the collector tables to hypertables with compression; without it, the service runs in plain-PostgreSQL mode, which is fully supported. No configuration flag either way. The detection is also **re-run hourly for as long as it says no** (#3815), so a service that fell back because the store was restarting, failing over or momentarily unreachable at its own start returns to hypertable mode within the hour instead of at the next restart.
- **A Windows that is current on its updates.** .NET 10 apps need them to start on a CPU with CET (a hardware protection). Without them the service and the viewer both stop at start with exit code `0x80131506`. Install all available Windows updates and restart. If you cannot do that yet, [a short-term workaround](#windows-stops-at-start-the-cet-error) exists.
- **No .NET runtime to install on Windows.** The service and the bundled `viewer\` folder in the zip carry their own .NET runtime. They are self-contained. A stock Windows Server needs nothing installed first. Runtime updates arrive with each Darling release. The Linux tarball is different: see [Run on Linux](../darling-quick-start.md#run-on-linux-docker-compose-or-systemd-1804). You need the .NET 10 SDK only to build from source.

### Configure darling.json

The service reads one JSON file. It resolves the path in this order:

1. An explicit path (when a component is handed one)
2. The `DARLING_CONFIG` environment variable
3. `darling.json` next to the service binary

The Windows installer writes a minimal `darling.json` for you, and the service starts with no monitored servers (it logs one line saying so); add the first one in the Viewer (Add Server) or with `--add-server`. The server's login needs grants first: `--grant-script --host <host>` prints the T-SQL for them (the Add Server dialog has a Copy grant script button). To write the file yourself, copy the shipped `darling.sample.json` (it lands next to the built binary) to `darling.json` and edit; an empty `servers` list is valid. Comments and trailing commas are allowed; property names are case-insensitive.

Minimal working example with the bundled store, which is the shipped default: one server, integrated auth. In managed mode the service runs its own bundled PostgreSQL, so you provision no database. See [Managed Bundled PostgreSQL](managed-postgresql.md#managed-bundled-postgresql).

```json
{
  "postgres": { "managed": true },
  "servers": [
    {
      "name": "SQL2022",
      "host": "SQL2022",
      "auth": "integrated",
      "excludedDatabases": []
    }
  ]
}
```

To use a PostgreSQL that you already run, replace the `postgres` block with a connection string and leave `servers` as it is:

```json
{
  "postgres": {
    "connectionString": "Host=localhost;Port=5432;Username=darling;Database=darling"
  }
}
```

**Integrated auth (recommended).** The service connects to monitored servers as the Windows account the service runs under — there is no separate Windows credential to configure. Grant that account the [permissions on monitored servers](monitored-servers.md#permissions-on-monitored-servers). The default install's virtual service account reaches *remote* servers as the collector machine's computer account (`DOMAIN\<machine>$`), so for integrated auth you will usually [run the service as a domain account or gMSA](#run-the-service-as-a-domain-account-or-gmsa) instead.

**SQL auth.** Set `"auth": "sql"`, a `username`, and an `encryptedPassword` produced by the `--encrypt-password` verb:

```
PerformanceMonitor.Darling.Service.exe --encrypt-password
```

It prompts for the password on stdin (so the plaintext never lands in your shell history) and prints a base64 DPAPI blob. Paste that blob into the server's `"encryptedPassword"`. The blob is protected with **DPAPI LocalMachine scope**, so an administrator can encrypt it interactively and the service account can decrypt it later on the same machine — but it is machine-bound: run `--encrypt-password` **on the machine that will run the service**, and re-encrypt if you move `darling.json` to another machine. A plaintext `"password"` also works as a dev convenience, but the service logs a warning every time it is used. The same slot also takes an **`env:NAME` or `file:/path` reference** (#1804): the service reads the named environment variable or the file's (trimmed) contents at connect time, nothing secret lands in `darling.json`, and no warning is logged — the supported shape on non-Windows hosts, and compose-`secrets:`-friendly everywhere. A missing or empty reference target is a configuration error naming both the setting and the target, never a silent empty password.

**Service principal.** Set `"auth": "serviceprincipal"`, the Entra application (client) id in `username`, and the client secret in `encryptedPassword`. `username` is required. Make the blob with the same `--encrypt-password` verb as for SQL auth.

```json
{
  "name": "AZSQL1",
  "host": "myserver.database.windows.net",
  "auth": "serviceprincipal",
  "username": "<application (client) id>",
  "encryptedPassword": "<output of --encrypt-password>"
}
```

**Managed identity.** Set `"auth": "managedidentity"`. There is no secret to store. A system-assigned identity needs no other field. A user-assigned identity puts its client id in `username`. The machine that runs the service must itself be an Azure resource with that identity. See [authentication](../authentication.md).

```json
{
  "name": "AZSQL2",
  "host": "myserver.database.windows.net",
  "auth": "managedidentity"
}
```

Each Entra identity needs a user in the database, and the service host needs a network route to the server. See [Azure SQL Database](monitored-servers.md#permissions-on-monitored-servers).

**excludedDatabases** (per server) removes databases from collection: per-database collectors skip them and the exclusion is spliced into the collector queries — the same filter Lite applies. An entry may hold `*` as a wildcard: `*` matches any run of characters, so `archive_*` skips every database whose name starts with archive_. The wildcard also covers databases created later. An entry made only of `*` is ignored; the Viewer and the MCP tool refuse it. There is a second, separate `alerts.excludedDatabases` list that excludes databases from blocking/deadlock/long-running-query **alert evaluation** without affecting collection.

### Validate the Config (Pre-flight)

Before installing the service, check that `darling.json` is well-formed and that every monitored server is reachable with the configured credentials:

```
PerformanceMonitor.Darling.Service.exe --test-connection
```

(`--validate-config` is an alias.) It validates the file, then connects to and probes each server, printing a `[PASS]`/`[FAIL]` line per server (SQL major version, engine edition, and whether the account has msdb access for failed-job alerts). It exits `0` only when the file is valid **and** every server is reachable, so it doubles as a deployment gate.

**Which server list it probes.** Once the store is reachable, its own registry (`config_monitored_servers`) is authoritative — not `darling.json`'s `servers` array, which is only a first-bootstrap seed. A server that is in the file but was never registered, or was since removed from the registry, is not a probe failure: it prints as a `WARNING` and is skipped, because the store — not the file — governs which servers actually run. Only when the store itself cannot be reached does this fall back to validating `darling.json`'s own list, with a `NOTE` saying so.

A PostgreSQL target reports what matters there instead — version, writer or reader, Aurora or not, and **how many of the PostgreSQL collectors will actually run against it**, naming the ones that will not:

```
  [PASS] aurora-writer: PostgreSQL 17 (server_version_num 170007), writer, Aurora — all 29 PostgreSQL collectors apply
  [PASS] aurora-reader: PostgreSQL 17 (server_version_num 170007), reader (in recovery), Aurora — 25 of 29 PostgreSQL collectors apply (skipped: pg_autovacuum_stats, pg_index_bloat, pg_index_usage_stats, pg_table_bloat_stats)
  [PASS] selfhosted:    PostgreSQL 15 (server_version_num 150012), reader (in recovery), not Aurora — 22 of 29 PostgreSQL collectors apply (skipped: pg_autovacuum_stats, pg_cpu_utilization, pg_index_bloat, pg_index_usage_stats, pg_io_stats, pg_table_bloat_stats, pg_wait_stats)
```

That count comes from the same [engine and version gate](postgresql-targets.md#postgresql-targets) the collector runner uses, not a separate list, so it is the real answer rather than an estimate — and it is the answer at *pre-flight*, before an empty table has to be explained weeks later. Add an explicit config path as a second argument if `darling.json` is not next to the exe and `DARLING_CONFIG` is not set. This is the same probe the Viewer's **Test Connection** button runs through the service.

One identity caveat: the verb connects as **you**, the console user — not as the service account. For `"auth": "integrated"` servers a `[PASS]` proves the server is reachable and the config is well-formed, but the grants that matter at runtime are the *service account's*: the per-server connect lines in the service log are the real proof (see [Run the service as a domain account or gMSA](#run-the-service-as-a-domain-account-or-gmsa)).

### Check Host/Store Sizing Settings

To choose a host size before you install, see the [store sizing guide](../darling-store-sizing.md).

For a managed store, check that the sizing-relevant settings (`shared_buffers`, `effective_cache_size`, `maintenance_work_mem`, `work_mem`, `timescaledb.max_background_workers`, `max_worker_processes`, `max_connections`, `max_wal_size`) still match what this host's current RAM, hypertable count and free disk would derive today:

```
PerformanceMonitor.Darling.Service.exe --check-settings [--json]
```

It prints the host facts (OS, containerization, CPUs, RAM) and the store facts (versions, size, lifetime buffer hit ratio, temp bytes, and how many bytes of uncompressed TimescaleDB chunks sit against RAM). Then it prints one row per setting: its live value, where that value came from, what this host would derive for it right now, and a verdict. The four verdicts are `matches`; `stale-after-hardware-change` (a managed block set it once, but re-deriving from the CURRENT host gives a different number — the case a RAM upgrade or an added hypertable creates, and the reason this verb exists); `operator-override` (an `ALTER SYSTEM`, or a hand-edited line after the managed blocks, is what is actually in force); and `not-managed` (a bring-your-own store, where this class never wrote a block to compare against). `--json` prints the same facts as JSON for scripting. This is diagnostic only: it never writes a setting, and the service always starts regardless of what it finds.

Exit codes: see [`--check-settings` in the command line reference](cli.md#exit-codes).

Exit codes for `--enable-collector` and `--disable-collector`: see [the command line reference](cli.md#exit-codes).

Every other verb, with its exit codes, platform rules and whether it needs the service running, is in the [command line reference](cli.md).

### Diagnostics Bundle

This section moved to [The command line reference](cli.md#diagnostics-bundle).

### Run It — Console Mode

The same executable serves interactive debugging and service installation; the Windows-service lifetime is a no-op when run from a console.

```
Darling\PerformanceMonitor.Darling.Service\bin\Release\net10.0\PerformanceMonitor.Darling.Service.exe
```

From a release zip, run `PerformanceMonitor.Darling.Service.exe` from the extracted folder. After a [build from source](#build-from-source), run the path above. Watch the log output: you should see the config load (`Loaded configuration from ...`), the store migrate (`Postgres store ready (schema v<N>, <M> migration(s) applied)`, which gives the store's schema version and how many migrations this start applied), the TimescaleDB detection result, and per-server connects. Per-collector run lines with row counts are at `Debug` and so are not in that output by default — add `--Logging:LogLevel:PerformanceMonitor.Darling.Service=Debug` to the command above to watch a first sweep collector by collector, or read the outcomes back from `collection_log` and the Viewer's Collection Health tab, which record every run at any level. See [Logs](operations.md#logs).

### Install as a Windows Service

**Scripted (recommended):** the packaged zips ship `install-darling.ps1` beside the service exe. Extract the zip to its final location (e.g. `C:\Program Files\PerformanceMonitorDarling` — see [below](#the-install-location-has-to-be-machine-scoped) for why that is preferred over a folder made directly under `C:\`), then double-click `Install-Darling.cmd` in that folder (it asks for administrator rights and runs the script with the execution policy bypassed for that one run only, leaving the machine's policy alone), or run `.\install-darling.ps1` from a PowerShell there (if it is not elevated, the script offers to restart itself elevated). It refuses a folder ordinary local users can already write to before anything else runs ([#4043](https://github.com/erikdarlingdata/PerformanceMonitor/issues/4043)), checks the install location and refuses anywhere the service could not read itself (see [below](#the-install-location-has-to-be-machine-scoped)), checks for `darling.json` (on a first install it writes a minimal one, the bundled store and no servers, and carries on: the service starts with no monitored servers and you add the first one afterwards in the Viewer's Add Server, so nothing needs editing first; `darling.sample.json` stays beside it as the full reference; a first install is refused if `darling.json` is an unedited copy of that sample, because the copy still names its example servers), runs the `--test-connection` pre-flight, registers the Event Log source, creates the service under the virtual account (or upgrades an existing install's binPath in place, preserving config/store/credentials), locks the install folder so only SYSTEM, Administrators and the service account can change what runs from it ([#4034](https://github.com/erikdarlingdata/PerformanceMonitor/issues/4034): a folder made directly under `C:\` otherwise lets any local user replace the service's binaries; the lock goes on before anything runs from the folder, and `upgrade-darling.ps1` applies it before laying a new build down, so an older install is closed at its next upgrade. No lock can undo a file swapped before it, which is what the #4043 check above catches instead — extract into a fresh folder and run the script straight away, and re-extract fresh if the folder has sat open on a box with other local users), starts it, and creates **Darling Viewer** shortcuts on the public Desktop and in the all-users Start Menu, so they show for every user and not only for the account that ran the installer (pin to taskbar from the Start Menu entry — Windows does not allow programmatic pinning). `uninstall-darling.ps1` reverses it, deliberately leaving the store/config in place unless you pass `-PurgeData`.

**Add the people who run the Viewer or the CLI to the operator group.** The installer creates the local group `PerformanceMonitor Darling Operators`, empty, and restricts `darling.json` to SYSTEM, Administrators, the service account and that group. `upgrade-darling.ps1` creates the group too when an older install does not have it yet. The service applies the same restriction at its next start. At the end, `install-darling.ps1` asks whether to add the account you are signed in to (default No). `upgrade-darling.ps1` adds no one. Until a person is added, they cannot run the Viewer or the CLI without elevation. See [Security & Least-Privilege Roles](security.md#security--least-privilege-roles) for who to add, why, and the scripted options.

#### Installing with the MSI

A release that includes `PerformanceMonitorDarling-<version>.msi` lets you install without extracting the zip. The MSI carries the same service, viewer and scripts as the zip. It installs the `PerformanceMonitor Darling` Windows service and adds a Start menu and desktop shortcut for the viewer.

To install, double-click the file and follow the wizard, or run this from an elevated prompt:

```
msiexec /i PerformanceMonitorDarling-<version>.msi /qn /norestart OPERATORACCOUNT=CONTOSO\jdoe WEBDASHBOARD=1
```

Keep `/norestart` in a silent install, upgrade or uninstall. Without it, Windows Installer restarts the machine by itself if it needs a restart. With it, `msiexec` returns 3010 when a restart is needed, and you choose the time.

These properties are available:

| Property | Effect |
|---|---|
| `INSTALLFOLDER` | The install folder. The default is `C:\Program Files\PerformanceMonitorDarling`. Setup stops and rolls back if any account other than SYSTEM, Administrators and TrustedInstaller can change files in the folder. A folder made directly under `C:\` is one of these, because it gets Modify for Authenticated Users from the drive. The MSI log (`msiexec /l*v`) names the accounts. Choose a folder under Program Files, or remove those permissions and run setup again. |
| `OPERATORACCOUNT` | A `DOMAIN\user` account to add to the `PerformanceMonitor Darling Operators` group. |
| `WEBDASHBOARD` | If you set `1`, the `darling.json` that setup writes has `web.enabled` on and a web token that setup makes for you. The token is stored encrypted in `web.network.encryptedToken`. The dashboard listens on this machine only and asks for that token. To show it, run `& "C:\Program Files\PerformanceMonitorDarling\PerformanceMonitor.Darling.Service.exe" --print-web-token` in an elevated PowerShell (use your install folder if you chose another). If `darling.json` already exists, setup ignores this property and leaves its web settings as they are. |
| `PURGEDATA` | If you set `1` on uninstall, the uninstall also deletes the store, and removes the `PerformanceMonitor Darling Operators` group when the install made it. A group an administrator made is kept. |

The MSI and the scripts must not manage the same install. If `install-darling.ps1` already installed the service on this machine, the MSI stops and changes nothing. To switch, run `uninstall-darling.ps1` from the script install's folder, which keeps `darling.json` and the store. Then run the MSI again with the same `INSTALLFOLDER`. To stay on the scripts, keep using `upgrade-darling.ps1`. In the other direction, `install-darling.ps1`, `upgrade-darling.ps1` and `uninstall-darling.ps1` refuse to run over an MSI install. Uninstall an MSI install from Settings, Apps.

A newer MSI upgrades an MSI install in place. It reinstalls into the folder of the first install, and it keeps `darling.json` and the store. When the store is large, stop the `PerformanceMonitor Darling` service before you upgrade from 3.16.0 or earlier. Uninstalling from Settings, Apps keeps `darling.json` and the store too, unless you set `PURGEDATA=1`.

The upgrade and rollback steps for an existing install are in [Running Darling day to day](admin.md#upgrading-an-existing-install).

#### The install location has to be machine-scoped

Extract to a local, machine-scoped path. **Use `C:\Program Files\PerformanceMonitorDarling`**, not a folder made directly under `C:\` (the older documented example, `C:\PerformanceMonitorDarling`, which `install-darling.ps1` now refuses unless you pass `-AcceptWritableExtraction`): `C:\Program Files` denies write to ordinary local users by default, while a fresh folder directly under `C:\` inherits `Authenticated Users: Modify` from the volume root the instant it is extracted, before `install-darling.ps1` has run a single line ([#4043](https://github.com/erikdarlingdata/PerformanceMonitor/issues/4043)). Either way, **not** anywhere under a user profile (`C:\Users\...`, including your Desktop or Downloads), and not a UNC path or a mapped drive.

The service runs as the unprivileged virtual account `NT SERVICE\PerformanceMonitor Darling`, never LocalSystem, because the bundled PostgreSQL refuses to run with administrative privileges. That account is not you, not SYSTEM, and not Administrators — and a user profile grants access to about those three and nobody else, so the service cannot read its own program files there. It installs cleanly and then fails: `initdb.exe` dies at `0xC0000135` (STATUS_DLL_NOT_FOUND) before it can report anything (#2185). A folder created under `C:\` inherits read + execute for `BUILTIN\Users` instead, which the virtual account is a member of, which is why that documented location still works for the *service* — the residual is the *write* grant the same inheritance carries for every other local user, which is what `C:\Program Files` avoids and what the next paragraph checks for. Network paths fail for a related reason: a virtual account [reaches the network as the computer account](https://learn.microsoft.com/en-us/sql/database-engine/configure-windows/configure-windows-service-accounts-and-permissions#virtual-accounts) rather than as you, and a mapped drive letter belongs to your logon session, which a service does not share.

**`install-darling.ps1` also refuses to run at all from a folder ordinary local users can already write to** ([#4043](https://github.com/erikdarlingdata/PerformanceMonitor/issues/4043), checked before anything else, including the install-tree lock below (#4034)): the lock only stops writes from the moment it runs, so a folder that was writable by someone else *before* that — the usual case is a fresh extract directly under `C:\` — may already hold a swapped binary the lock can never undo. The refusal names the principals and points you at `C:\Program Files\...`. For a folder that already holds an install (the service is registered, or `darling.json` or `pg-runtime` is there), the refusal gives the numbered steps instead: stop the service, extract the new zip into a new, empty `C:\Program Files\PerformanceMonitorDarling`, copy `darling.json` into it first (plus any certificate or key it points at, and `darling-keys` when `postgres.managed` is `false`), run `install-darling.ps1` from the new folder (it re-points the existing service; the logon account, credentials and store are not touched), start the service and check it collects, then delete the old folder. `upgrade-darling.ps1` gives the same steps. The service's own account (`NT SERVICE\PerformanceMonitor Darling`) is never listed as a finding in that folder, whether or not the service is registered today. `-AcceptWritableExtraction` skips it for a dev loop that extracts somewhere deliberately writable; it is not for a real install.

`install-darling.ps1` refuses a fresh install in any of these locations rather than leaving you a service that cannot start. A service registered by hand instead — the manual `sc create` path below, which the installer never sees — gets the same diagnosis from the service itself: on start, ahead of reading `darling.json` and long before the store bootstrap, it logs one critical line naming the path, why its own account cannot read it, and where to move it, so the cause is above the failure rather than three messages downstream of it. To move an existing install, stop the service, move the folder, and re-run `install-darling.ps1` from the new location — it updates the service's binPath in place and leaves your `darling.json`, store data, and credentials alone.

**Manual:** publish (or copy the build output) to a stable path, put `darling.json` next to the exe (or set `DARLING_CONFIG` as a machine environment variable), then register it:

```
dotnet publish Darling/PerformanceMonitor.Darling.Service/PerformanceMonitor.Darling.Service.csproj -c Release -o "C:\Program Files\PerformanceMonitorDarling"
```

```
sc create "PerformanceMonitor Darling" binPath= "\"C:\Program Files\PerformanceMonitorDarling\PerformanceMonitor.Darling.Service.exe\"" start= auto obj= "NT SERVICE\PerformanceMonitor Darling"
```

```
sc start "PerformanceMonitor Darling"
```

Also register the service's Windows event source once, from the same elevated shell — event-source registration requires elevation, and the virtual service account cannot do it itself (without this, Event Log diagnostics are silently dropped; the file log under `%ProgramData%\PerformanceMonitorDarling\logs` works regardless):

```
powershell -NoProfile -Command "New-EventLog -LogName Application -Source 'PerformanceMonitor Darling' -ErrorAction SilentlyContinue"
```

The `obj=` clause runs the service under a **virtual service account** (`NT SERVICE\<service name>` — password-less, per-service SID, unprivileged; the same convention SQL Server itself uses). That is the right account for SQL-auth monitoring, and with `postgres.managed = true` it is more than a preference: PostgreSQL refuses to execute with administrative privileges, so don't run the service as LocalSystem — a least-privilege account keeps the bundled store's initdb/start path on ground PostgreSQL supports. For integrated auth to monitored servers, [run the service as a domain account or gMSA](#run-the-service-as-a-domain-account-or-gmsa) instead. Note the space after `binPath=`, `start=`, and `obj=` — `sc` requires it.

One managed-mode handoff gotcha: if you test-drove the service from a console first, the bundled store's data directory belongs to *your* account, and the service account may not be able to write it. Point the service at a fresh `postgres.dataDirectory` (or delete the test directory) rather than fighting ACLs.

#### Run the service as a domain account or gMSA

With `"auth": "integrated"`, the monitoring identity **is** the service's Log On account — nothing in `darling.json` names a Windows account, and there is no separate credential to set. The default virtual account carries only the *machine* identity onto the network (remote servers see `DOMAIN\<collector-machine>$`), so for integrated auth against remote servers you almost always want a real AD service account or, better, a gMSA. Switching is a Windows-side change plus a SQL-side grant, with one file-permission step in the middle that bites everyone who skips it:

1. **Change the Log On account.** Stop the service, then **Services.msc → PerformanceMonitor Darling → Log On → This account** — that route also grants the account the *Log on as a service* right automatically. Or from an elevated prompt (with `sc config` you grant *Log on as a service* yourself, via secpol.msc or GPO):

   ```
   sc config "PerformanceMonitor Darling" obj= "DOMAIN\svc-account" password= "ThePassword"
   ```

   A gMSA works the same way with an empty password: `obj= "DOMAIN\gmsa-name$" password= ""`. Keep the account **out of the local Administrators group**: with `postgres.managed = true` the bundled PostgreSQL refuses to run with administrative privileges, exactly as it refuses LocalSystem.

2. **Grant the account on every monitored server** — a Windows login holding the same [permissions on monitored servers](monitored-servers.md#permissions-on-monitored-servers) (the `GRANT`s there apply to a Windows login unchanged):

   ```sql
   USE [master];
   CREATE LOGIN [DOMAIN\svc-account] FROM WINDOWS;
   ```

3. **Re-grant the service's own files — the step people miss.** The service deliberately locks its files down to SYSTEM, Administrators, and the account it was *running as*; the new account is on none of those ACLs, and the service will fail to read its config or write its store. One-time, from an elevated prompt, before starting the service:

   ```
   icacls "C:\ProgramData\PerformanceMonitorDarling" /grant "DOMAIN\svc-account:(OI)(CI)F"
   icacls "C:\ProgramData\PerformanceMonitorDarling\logs" /grant "DOMAIN\svc-account:(OI)(CI)F"
   icacls "C:\Program Files\PerformanceMonitorDarling\darling.json" /grant "DOMAIN\svc-account:F"
   ```

   Adjust the last path to wherever `darling.json` sits beside the service exe. The first grant covers the store folder and, in managed mode, the data directory. The `logs` folder has its own protected ACL that does **not** inherit the folder grant, so it gets its own line. On its next start the service re-asserts the tight ACL itself — now including the new account — so this does not need repeating.

   In managed-store mode there is one more grant: the store's superuser credential `pg-credential.dpapi` (beside the data directory, under `C:\ProgramData\PerformanceMonitorDarling` by default) also has a protected ACL that does **not** inherit the folder grant, so grant the new account on the file directly:

   ```
   icacls "C:\ProgramData\PerformanceMonitorDarling\pg-credential.dpapi" /grant "DOMAIN\svc-account:F"
   ```

   **No ownership step is needed when the service was running as the default virtual account** (the `NT SERVICE\PerformanceMonitor Darling` account `install-darling.ps1` creates). The service and `install-darling.ps1` trust a store item owned by SYSTEM, Administrators, TrustedInstaller, the account the service runs as, or *this service's own service SID* (`NT SERVICE\PerformanceMonitor Darling`, `S-1-5-80-…`), and everything the virtual account created is owned by that SID. Ownership is only a step when the service has already run as *another* account (a second switch, from one domain account or gMSA to the next): that account then owns the items, and the service refuses them as a possible pre-plant. Hand ownership to Administrators, which is trusted across any later account change, from an elevated prompt with the service stopped:

   `/T` follows a junction or symbolic link into whatever it points at and changes that too. First list the links with `dir /s /a:l "C:\ProgramData\PerformanceMonitorDarling"` and remove each one (`rmdir "<link>"` removes the link and keeps what it points at). Make the links again after the command.

   ```
   icacls "C:\ProgramData\PerformanceMonitorDarling" /setowner "*S-1-5-32-544" /T /C /L
   ```

   The sibling role credentials (the admin/viewer/mcp `.dpapi` files) self-heal — a role password can be re-asserted, a superuser's cannot — so expect one-time `discarding and regenerating` warnings on the first start, not faults.

4. **Start the service and verify from its log** (`%ProgramData%\PerformanceMonitorDarling\logs`): the per-server connect lines are the proof that the *service account's* grants work. `--test-connection` from your console runs as you, not the service account — see the [pre-flight note above](#validate-the-config-pre-flight).

Nothing else moves: anything encrypted with `--encrypt-password` (SQL-auth server passwords, SMTP) survives the account change, because those blobs are DPAPI **machine**-scope, not account-scope — and collected data is untouched. Later `install-darling.ps1` upgrades preserve a custom Log On account and harden `darling.json` for the account the service actually runs as.

### Build from source

You need the .NET 10 SDK to build from source. A release zip needs no SDK.

Build from the repository root:

```
dotnet build Darling/PerformanceMonitor.Darling.Service/PerformanceMonitor.Darling.Service.csproj -c Release
```

```
dotnet build Darling/PerformanceMonitor.Darling.Viewer/PerformanceMonitor.Darling.Viewer.csproj -c Release
```

### Windows stops at start: the CET error

.NET 10 apps need a Windows that is current on its updates to start on a CPU with CET (a hardware protection). We saw this on Windows Server 2022 build 20348.1366. Without the updates the service and the viewer both stop at start. The exit code is `0x80131506` and stderr shows this message:

```text
Fatal error. Your Windows doesn't fully support CET. Please install all available Windows updates.
```

`install-darling.ps1` recognises that message in its pre-flight and stops with a plain message instead of asking whether to install anyway. The fix is to install all available Windows updates and restart. If you cannot do that yet, there is a short-term workaround. Run these from an elevated PowerShell before you install or start. Each turns off one protection (`UserShadowStack`, the hardware-enforced stack protection) for one Darling exe:

```powershell
Set-ProcessMitigation -Name PerformanceMonitor.Darling.Service.exe -Disable UserShadowStack
Set-ProcessMitigation -Name PerformanceMonitor.Darling.Viewer.exe -Disable UserShadowStack
```

This weakens that program's protection, so treat it as a stopgap. To undo it once Windows is patched, remove the values the first command wrote:

```powershell
$ifeo = 'HKLM:\SOFTWARE\Microsoft\Windows NT\CurrentVersion\Image File Execution Options'
foreach ($exe in 'PerformanceMonitor.Darling.Service.exe', 'PerformanceMonitor.Darling.Viewer.exe') {
    Remove-ItemProperty -Path "$ifeo\$exe" -Name MitigationOptions, MitigationAuditOptions, EAFModules -ErrorAction SilentlyContinue
}
```

On Windows Server 2022 build 20348.5622, `Set-ProcessMitigation -Remove -Disable UserShadowStack` did not remove the setting (it returned `C000000D`). `Set-ProcessMitigation -Reset` failed too ("Invalid input parameters"). The registry way above worked. The `Set-ProcessMitigation -Disable` command writes three values (`MitigationOptions`, `MitigationAuditOptions`, `EAFModules`) under the exe's key in `Image File Execution Options`. The undo removes only those values and leaves any other value on that key alone. Restart the program afterwards. The first command is described in Microsoft's [Set-ProcessMitigation](https://learn.microsoft.com/en-us/powershell/module/processmitigations/set-processmitigation) reference.

## Where PowerShell is used, and installing without it

Darling needs PowerShell only to install, upgrade and uninstall, and for a few operator commands. Normal collection does not run it.

### Where PowerShell is used

- The scripts `install-darling.ps1`, `upgrade-darling.ps1` and `uninstall-darling.ps1` are PowerShell scripts. All three load `darling-install-common.ps1` from their own folder and stop when it is missing or its signature does not match theirs, so never copy one script on its own. `Install-Darling.cmd` only starts `install-darling.ps1` as administrator, with the execution policy bypassed for that one run.
- The MSI is not a way around PowerShell. Its custom actions run `install-darling.ps1` and `uninstall-darling.ps1` under Windows PowerShell 5.1. The install folder check runs PowerShell too, and so does the action that stops the service before an upgrade. An MSI uninstall from Settings, Apps runs it too.
- The running service reads the firewall rules with `Get-NetFirewallRule` through `powershell.exe`. It does this once for each network surface (store, MCP and web) when the service starts. The check only reads. If `powershell.exe` cannot run, the service logs one warning for each surface it checks, so up to three. A warning is logged again only when the answer for that surface changes. Collection is not affected.
- These command line verbs use PowerShell: `--configure-firewall`, the offer to restart the service after `--enable-*` and `--disable-*`, and the `Service:` line in the status output. Without PowerShell, `--configure-firewall` and the restart offer print a PowerShell command, which is no help on a machine without it. For the firewall, use the `netsh` rule in [install step 13](#install-by-hand) instead. To restart, use `sc stop` and `sc start`. When `powershell.exe` cannot start, the status line reads "status unavailable". Use `sc query` for the real state. A working PowerShell prints "not installed (or status unavailable)" for a service that does not exist.

PowerShell is not used by the Viewer, and it is not used by collection, the store, alerting, the web dashboard or MCP. The service sets file permissions with Windows calls, not with PowerShell.

### Install, upgrade and uninstall with only cmd.exe

This path is for the default service account `NT SERVICE\PerformanceMonitor Darling`. It does what the three scripts do, with `sc.exe`, `icacls`, `net localgroup`, `netsh`, `certutil` and `tar`. These all ship with Windows. Run every command from an elevated Command Prompt. This path is for a script install. Do not use it on an MSI install.

Two things are not done by these commands:

- The Event Log source. The script registers it with a .NET call. The service registers the source itself on an elevated run. So stop the service and start `PerformanceMonitor.Darling.Service.exe` once from an elevated Command Prompt, as in [Run It, Console Mode](#run-it--console-mode). Stop it with Ctrl+C. Until the source exists, the service writes no Windows Event Log entries. The file log under `C:\ProgramData\PerformanceMonitorDarling\logs` is not affected.
- The **Darling Viewer** shortcuts. Run `viewer\PerformanceMonitor.Darling.Viewer.exe` from the install folder, or make a shortcut in Explorer.

#### Install by hand

The commands use `C:\Program Files\PerformanceMonitorDarling` as the install folder. If your install folder differs, use your own path.

1. Check the zip against `SHA256SUMS.txt` from the same release page. The two hashes must match.

```
certutil -hashfile PerformanceMonitorDarling-<version>.zip SHA256
```

2. Make the install folder and extract the zip into it. Do not use a folder under a user profile, such as `C:\Users\<name>\Desktop`. The service account cannot read it, and the script refuses an install root there.

```
mkdir "C:\Program Files\PerformanceMonitorDarling"
```

```
tar -xf PerformanceMonitorDarling-<version>.zip -C "C:\Program Files\PerformanceMonitorDarling"
```

3. Check that ordinary users cannot write to the folder. If they can, the script refuses to go on. List the permissions of the folder and everything in it.

```
icacls "C:\Program Files\PerformanceMonitorDarling" /T
```

The script allows write rights only to `NT AUTHORITY\SYSTEM`, `BUILTIN\Administrators`, `NT SERVICE\TrustedInstaller`, the administrator who runs it and the other direct members of the Administrators group. The service account `NT SERVICE\PerformanceMonitor Darling` is also allowed, but only on `darling.json`, its `darling.json.bak-` copies, `pg-runtime`, `pg-runtime-prev` and `darling-keys`. A `CREATOR OWNER` line that only inherits is ignored.

If any other principal has one of these rights on any line, stop: `(F)`, `(M)`, `(W)`, `(WD)`, `(AD)`, `(WA)`, `(WEA)`, `(D)`, `(DC)`, `(WDAC)` or `(WO)`. The usual ones are `BUILTIN\Users`, `NT AUTHORITY\Authenticated Users`, `Everyone` and `NT AUTHORITY\INTERACTIVE`. Extract to a folder that they cannot write to. A folder made directly under `C:\` is one of these.

The script also stops for a junction or link anywhere in the tree. This command lists only junctions and links. "File Not Found" means there are none.

```
dir /s /al "C:\Program Files\PerformanceMonitorDarling"
```

It also stops for a hard link on `darling.json` or a `darling.json.bak-` copy. A hard link is a file with more than one name. On an upgrade, run this for each of those files. The list must show one name.

```
fsutil hardlink list "<path>"
```

4. Lock the install folder. These three commands stop inheritance, remove the broad groups, and give Users read and execute only.

```
icacls "C:\Program Files\PerformanceMonitorDarling" /inheritance:d
```

```
icacls "C:\Program Files\PerformanceMonitorDarling" /remove:g *S-1-5-11 *S-1-5-32-545 *S-1-1-0 *S-1-5-4
```

```
icacls "C:\Program Files\PerformanceMonitorDarling" /grant "*S-1-5-32-545:(OI)(CI)RX"
```

5. Check the owner of every file. Each owner must be `BUILTIN\Administrators`, `NT AUTHORITY\SYSTEM` or `NT SERVICE\TrustedInstaller`. The script also accepts the administrator who extracted the zip. A tree the service has run in differs. The service account owns `darling.json`, its `darling.json.bak-` copies and the contents of `pg-runtime`, `pg-runtime-prev` and `darling-keys`. That is correct, so leave it.

```
dir /q /s "C:\Program Files\PerformanceMonitorDarling"
```

If a path has another owner, run these two commands for that path only. Do not run them on a file that has more than one name (a hard link). Delete that name, or extract the file again.

```
icacls "<path>" /setowner *S-1-5-32-544 /L
```

```
icacls "<path>" /reset /C
```

The second command makes the path inherit from its folder again, and removes any entry set on the path itself.

6. Create `darling.json` with Notepad. Do not copy `darling.sample.json`. The sample is a reference for the settings. It names two example servers, and the first start registers them. The script refuses a first install whose `darling.json` is an unedited copy of it. When `darling.json` is missing, the script writes the file below. It has no servers, because you add the first one in the Viewer. It sets `web.allowAdminWrites` to `true`, as the script does for a new file.

```
{
  "postgres": {
    "managed": true,
    "port": 5641
  },
  "web": {
    "allowAdminWrites": true
  },
  "servers": []
}
```

Add any other setting you need from [step 4](#step-4-write-darlingjson), such as the `network` blocks that step 13 reads.

7. Run the pre-flight from [step 5](#step-5-pre-flight).

```
"C:\Program Files\PerformanceMonitorDarling\PerformanceMonitor.Darling.Service.exe" --test-connection
```

8. Create the service. It starts automatically and runs as the virtual account.

```
sc create "PerformanceMonitor Darling" binPath= "\"C:\Program Files\PerformanceMonitorDarling\PerformanceMonitor.Darling.Service.exe\"" start= auto obj= "NT SERVICE\PerformanceMonitor Darling"
```

The installer script does not set failure actions, so this path does not set them either.

`install-darling.ps1` (which the MSI also runs) and `upgrade-darling.ps1` set the service's preshutdown time-out to 315 seconds (#11703). The service stops the bundled PostgreSQL when Windows asks it to prepare for a shutdown, and Windows waits only 10 seconds for that by default. The service gives its own stop up to 300 seconds. Its web, MCP, metrics and Slack parts take up to 40 seconds. The worker's drains and flushes take up to 50 seconds, and the store's stop takes up to 210 seconds. The extra 15 seconds are for the process to exit. `sc.exe` has no switch for the time-out. A hand install adds the registry value below, which Windows reads at its next restart, and `upgrade-darling.ps1` later sets it at once.

```
reg add "HKLM\SYSTEM\CurrentControlSet\Services\PerformanceMonitor Darling" /v PreshutdownTimeout /t REG_DWORD /d 315000 /f
```

9. Create the operator group. Use this exact description. `uninstall-darling.ps1 -PurgeData` removes only a group that has it. If the group already exists, skip this command.

```
net localgroup "PerformanceMonitor Darling Operators" /add /comment:"Members can run the PerformanceMonitor Darling Viewer and CLI without elevation (read access to darling.json and the store role credentials)."
```

10. Restrict `darling.json`. The first command stops inheritance and sets the access. SYSTEM, Administrators and the service account get full control. The operator group gets read. The second command makes the service account the owner.

```
icacls "C:\Program Files\PerformanceMonitorDarling\darling.json" /inheritance:r /grant:r "*S-1-5-18:F" "*S-1-5-32-544:F" "NT SERVICE\PerformanceMonitor Darling:F" "PerformanceMonitor Darling Operators:R"
```

```
icacls "C:\Program Files\PerformanceMonitorDarling\darling.json" /setowner "NT SERVICE\PerformanceMonitor Darling" /L
```

11. Give the service account read and execute on the install folder. It also needs Modify on its two runtime folders. Make the folders first.

```
icacls "C:\Program Files\PerformanceMonitorDarling" /grant:r "NT SERVICE\PerformanceMonitor Darling:(OI)(CI)RX"
```

```
mkdir "C:\Program Files\PerformanceMonitorDarling\pg-runtime"
```

```
mkdir "C:\Program Files\PerformanceMonitorDarling\pg-runtime-prev"
```

```
icacls "C:\Program Files\PerformanceMonitorDarling\pg-runtime" /grant "NT SERVICE\PerformanceMonitor Darling:(OI)(CI)M"
```

```
icacls "C:\Program Files\PerformanceMonitorDarling\pg-runtime-prev" /grant "NT SERVICE\PerformanceMonitor Darling:(OI)(CI)M"
```

12. Lock the store folder. If `postgres.managed` is `false`, skip this step. This is the folder that holds `postgres.dataDirectory`. By default it is `C:\ProgramData\PerformanceMonitorDarling`. Do not delete a store that already exists. A reinstall meets the store that the last install or the service made, and deleting it deletes the collected history.

Look at the owner of the folder first. This command lists the owner of the folder. If it prints nothing, the folder does not exist.

```
dir /q /a "C:\ProgramData" | findstr /C:"PerformanceMonitorDarling"
```

- The folder is owned by `NT AUTHORITY\SYSTEM`, `BUILTIN\Administrators`, `NT SERVICE\TrustedInstaller`, `NT SERVICE\PerformanceMonitor Darling` or the account the service logs on as. Keep it, skip the `mkdir`, and run the two `icacls` commands below. The script does the same.
- The folder is owned by anyone else. You did not make it, and the script refuses it. Delete it and make a new one. If it is your own store, for example after you changed the service's Log On account, take ownership first, then run the two `icacls` commands. The first command below makes Administrators the owner of the folder and everything in it.

Before you run it, remove every junction or symbolic link below the folder, as the paragraphs after it describe. `/T` follows a link into whatever it points at and changes that too.

```
icacls "C:\ProgramData\PerformanceMonitorDarling" /setowner *S-1-5-32-544 /T /C /L
```

If you made the folder yourself, its items can also carry your account's grants, and one `/setowner` leaves those in place. `upgrade-darling.ps1` runs the four commands below for you, and prints each one, on a store the previous release was running when the account running the script or an administrator owns it. It stops before it changes anything when the store holds a junction or symbolic link anywhere below the folder, or when anyone else owns it. If another account was granted write access to the store, the script says that account could change the store's files. Review `postgresql.conf`, `postgresql.auto.conf`, `pg_hba.conf` and `pg_ident.conf` before the service starts. The script does not pause for that review. Run it with `-Check` first to get the same report without stopping the service or changing anything. If the script cannot fix or lock the folder after it has stopped the service, it ends with the service stopped and prints the four commands. Run them, then run `upgrade-darling.ps1` again with the same arguments. It finishes the upgrade and starts the service.

To fix the whole folder by hand, `icacls` follows a junction or symbolic link into whatever it points at and changes that too. List the links with `dir /s /a:l "C:\ProgramData\PerformanceMonitorDarling"` and remove each one (`rmdir "<link>"` removes the link and keeps what it points at). Then run the four commands from an elevated prompt, in this order, and make the links again. Put your own folder path in each command. `PerformanceMonitor Darling` is the service name.

```
icacls "C:\ProgramData\PerformanceMonitorDarling" /setowner "*S-1-5-32-544" /T /C /L
icacls "C:\ProgramData\PerformanceMonitorDarling" /reset /C /L
icacls "C:\ProgramData\PerformanceMonitorDarling" /inheritance:r /grant "*S-1-5-18:(OI)(CI)F" "*S-1-5-32-544:(OI)(CI)F" "NT SERVICE\PerformanceMonitor Darling:(OI)(CI)F"
icacls "C:\ProgramData\PerformanceMonitorDarling\*" /reset /T /C /L
```

- The folder does not exist. Make it.

```
mkdir "C:\ProgramData\PerformanceMonitorDarling"
```

The next two commands make Administrators the owner, stop inheritance, and give SYSTEM, Administrators and the service account full control. The operator group can only pass through the folder.

```
icacls "C:\ProgramData\PerformanceMonitorDarling" /setowner *S-1-5-32-544
```

```
icacls "C:\ProgramData\PerformanceMonitorDarling" /inheritance:r /grant:r "*S-1-5-18:(OI)(CI)F" "*S-1-5-32-544:(OI)(CI)F" "NT SERVICE\PerformanceMonitor Darling:(OI)(CI)F" "PerformanceMonitor Darling Operators:(X,S)"
```

13. Add the firewall rule. The script does not make the rules itself. It runs `PerformanceMonitor.Darling.Service.exe --configure-firewall`, and the exe makes them. The exe opens a rule for a surface only when three things are true. The surface listens beyond this machine, so its `listen` setting in `postgres.network`, `mcp.network` or `web.network` is not loopback. The surface is enabled. Its `allowFrom` is valid. MCP and web are enabled by `mcp.enabled` and `web.enabled`, or by the Viewer's switch once the store holds one. The store has no switch. It counts when `postgres.managed` is `true`. A surface that is not enabled gets no rule. Make one rule for each surface that meets all three. Use the port of that surface. For `remoteip`, use the `allowFrom` setting of that block. For MCP and web it can be a list of CIDR ranges, with commas and no spaces. For the store (`postgres.network.allowFrom`) it is ONE CIDR range, never a list.

The exe removes a rule of the same name before it adds one. `netsh add` does not, and a second `add` makes a duplicate. So run the delete first. It prints an error when no rule has the name. That is fine.

```
netsh advfirewall firewall delete rule name="PerformanceMonitor Darling MCP (port <port>)"
```

```
netsh advfirewall firewall add rule name="PerformanceMonitor Darling MCP (port <port>)" dir=in action=allow protocol=TCP localport=<port> remoteip=<allowFrom>
```

The rule names for the other two surfaces are `PerformanceMonitor Darling Web (port <port>)` and `PerformanceMonitor Darling store (port <port>)`. The service checks these names at each start, so use them exactly. If you change a port later, delete the old rule by name with the delete command. `netsh` cannot delete by wildcard.

14. Start the service.

```
sc start "PerformanceMonitor Darling"
```

15. Add each person who runs the Viewer or the CLI without elevation to the operator group. They must sign out and back in. Then do [step 7](#step-7-wait-about-two-minutes).

```
net localgroup "PerformanceMonitor Darling Operators" DOMAIN\user /add
```

#### Upgrade by hand

Extract the new zip to a staging folder first, in a place that only administrators can write to. The commands use `C:\Program Files\PerformanceMonitorDarling-staging\<version>`. Do not extract over the install folder. If you moved the install folder or the service runs from another path, use that path.

1. Stop the service. Run the query until it shows `STOPPED`. A stop request is not a stopped service.

```
sc stop "PerformanceMonitor Darling"
```

```
sc query "PerformanceMonitor Darling"
```

2. Close anything that runs from the install folder, such as the Viewer or a `psql.exe` window. If the script finds such a process, it stops.
3. Record the hash of `darling.json`.

```
certutil -hashfile "C:\Program Files\PerformanceMonitorDarling\darling.json" SHA256
```

4. Make the backup folder. The script names it `_rollback_manual_` and a UTC stamp, `yyyyMMdd-HHmmss`. It restricts the folder to SYSTEM and Administrators, then copies only the files in the install folder, not its subfolders.

```
mkdir "C:\Program Files\PerformanceMonitorDarling\_rollback_manual_<yyyyMMdd-HHmmss>"
```

```
icacls "C:\Program Files\PerformanceMonitorDarling\_rollback_manual_<yyyyMMdd-HHmmss>" /inheritance:r /grant:r "*S-1-5-18:(OI)(CI)F" "*S-1-5-32-544:(OI)(CI)F" /T /L
```

```
xcopy "C:\Program Files\PerformanceMonitorDarling\*" "C:\Program Files\PerformanceMonitorDarling\_rollback_manual_<yyyyMMdd-HHmmss>\" /H /Y
```

The script also restricts each `darling.json` and `.dpapi` copy to SYSTEM and Administrators. The first `icacls` command does this for the whole folder, because the folder no longer inherits. The script keeps the newest three backups. Delete older ones by hand.

5. Copy the new build over the install folder.

```
xcopy "C:\Program Files\PerformanceMonitorDarling-staging\<version>\*" "C:\Program Files\PerformanceMonitorDarling\" /E /H /Y
```

The copy leaves behind any file that an earlier build shipped and the new build does not. The script names those files, and `upgrade-darling.ps1 -RemoveStaleFiles` removes them. By hand they stay where they are. To find them, list both zips with `tar -tf` and compare the two lists.

6. Record the hash of `darling.json` again. It must equal the hash from step 3. The zip ships only `darling.sample.json`, so a difference means that something is wrong. Compare with the backup before you start the service.

```
certutil -hashfile "C:\Program Files\PerformanceMonitorDarling\darling.json" SHA256
```

7. Lock the install folder again. Run the commands from install steps 3 to 5. Step 5 leaves the files owned by the service account alone. Then run the two `icacls` commands for `pg-runtime` and `pg-runtime-prev` from install step 11. If step 5 reset `darling.json`, repeat install step 10. The copy can add files that inherit from the folder. A build from before the group existed also needs install step 9. Repeat the two `icacls` commands of install step 12 on every upgrade. The script locks the store folder again each time, not only after a move.
8. Start the service, and do [step 7](#step-7-wait-about-two-minutes). Run `--test-connection` as in install step 7.

```
sc start "PerformanceMonitor Darling"
```

To roll back, stop the service. The backup holds the files in the root of the install folder only, so it is half of a revert. Extract the previous version's zip over the install folder, then copy the files from the newest `_rollback_manual_` folder over it. Then start the service. The notes on [rolling back to an older build](admin.md#rolling-back-to-an-older-build) apply too.

#### Uninstall by hand

1. Stop the service and wait for `STOPPED`. Then delete it.

```
sc stop "PerformanceMonitor Darling"
```

```
sc query "PerformanceMonitor Darling"
```

```
sc delete "PerformanceMonitor Darling"
```

2. Remove the firewall rules. List the rules whose names start with `PerformanceMonitor Darling`. Delete each one by its exact name.

```
netsh advfirewall firewall show rule name=all | findstr /C:"PerformanceMonitor Darling"
```

```
netsh advfirewall firewall delete rule name="PerformanceMonitor Darling MCP (port <port>)"
```

3. If you gave a person a direct entry on `darling.json`, `pg-admin-credential.dpapi` or `pg-viewer-credential.dpapi`, remove it. The two `.dpapi` files are in the store folder. `<account>` is that person.

```
icacls "C:\Program Files\PerformanceMonitorDarling\darling.json" /remove:g "<account>"
```

```
icacls "C:\ProgramData\PerformanceMonitorDarling\pg-admin-credential.dpapi" /remove:g "<account>"
```

```
icacls "C:\ProgramData\PerformanceMonitorDarling\pg-viewer-credential.dpapi" /remove:g "<account>"
```

4. Delete the **Darling Viewer** shortcuts that you made. The installer script puts them on the all-users Desktop and in the all-users Start Menu.

The uninstall script leaves the install folder, `darling.json`, the operator group and `C:\ProgramData\PerformanceMonitorDarling` in place. Do the same, and the install can come back with the install steps. To also delete the data, use the next two commands. This cannot be undone. It deletes the store with all collected history, the store credentials and the logs. If `postgres.dataDirectory` names a folder outside `C:\ProgramData\PerformanceMonitorDarling`, delete that store folder yourself.

```
rmdir /s /q "C:\ProgramData\PerformanceMonitorDarling"
```

Remove the operator group only when the install made it. Run the first command and read the `Comment` line. If it matches the description in install step 9, run the second command.

```
net localgroup "PerformanceMonitor Darling Operators"
```

```
net localgroup "PerformanceMonitor Darling Operators" /delete
```

## Where to go next

| For | Read |
|---|---|
| The desktop app | [The WPF viewer](viewer.md) |
| The browser view | [The web dashboard](web-dashboard.md) |
| An LLM client | [MCP server](../mcp-server.md#darling) |
| Every config field, in detail | [Darling operator guide](../../Darling/README.md) |
| Permissions on monitored servers | [Permissions](monitored-servers.md#permissions-on-monitored-servers) |
| The LAN endpoints in full | [Opt-in Network Endpoints](network-endpoints.md) |
| The store, retention, TimescaleDB | [Operations](operations.md) |
| What each collector gathers and when | [How collection works](../how-collection-works.md) |
| Pointing Darling at a PostgreSQL target | [PostgreSQL first-target runbook](../postgres-first-target-runbook.md) |
