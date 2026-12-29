# SQL Server Performance Monitor

<p align="center">
  <a href="https://github.com/erikdarlingdata/PerformanceMonitor/releases/latest"><img src="https://img.shields.io/github/v/release/erikdarlingdata/PerformanceMonitor?style=for-the-badge" alt="Latest Release"></a>
  <a href="https://github.com/erikdarlingdata/PerformanceMonitor/blob/main/LICENSE"><img src="https://img.shields.io/github/license/erikdarlingdata/PerformanceMonitor?style=for-the-badge" alt="License: MIT"></a>
  <a href="https://github.com/erikdarlingdata/PerformanceMonitor/stargazers"><img src="https://img.shields.io/github/stars/erikdarlingdata/PerformanceMonitor?style=for-the-badge" alt="GitHub stars"></a>
  <a href="https://github.com/erikdarlingdata/PerformanceMonitor/releases"><img src="https://img.shields.io/github/downloads/erikdarlingdata/PerformanceMonitor/total?style=for-the-badge" alt="Total downloads"></a>
</p>

Free, open-source monitoring for SQL Server and PostgreSQL. It replaces the tools charging you thousands per server per year. It includes specialized collectors, real-time alerts, and a built-in MCP server for AI analysis. Nothing phones home. Your data stays on your server and your machine.

If you pay for a monitoring tool now, read the comparison for yours.

[Redgate SQL Monitor](https://erikdarling.com/redgate-sql-monitor-renewal-free-alternative/) · [SQL Sentry](https://erikdarling.com/solarwinds-sql-sentry-renewal-free-alternative/) · [SolarWinds DPA](https://erikdarling.com/solarwinds-dpa-renewal-free-alternative/) · [Idera SQL Diagnostic Manager](https://erikdarling.com/idera-sql-diagnostic-manager-renewal-free-alternative/) · [Quest Spotlight](https://erikdarling.com/your-quest-spotlight-on-sql-server-enterprise-renewal-is-coming-up-heres-what-free-looks-like-in-2026/) · [Datadog Database Monitoring](https://erikdarling.com/datadog-database-monitoring-cost-free-alternative/) · [Database Health Monitor](https://erikdarling.com/database-health-monitor-renewal-free-alternative/)

Lite and Darling monitor SQL Server, and Darling also monitors PostgreSQL.

| Platform | Lite | Darling |
|---|---|---|
| SQL Server 2016 SP2 to 2025 (2017 needs CU3 or later) | Yes | Yes |
| Azure SQL Database, Azure SQL Managed Instance | Yes | Yes |
| Amazon RDS for SQL Server, Google Cloud SQL for SQL Server | Yes | Yes |
| PostgreSQL 14 to 19, self-hosted (best effort on 10 to 13) | No | Yes |
| PostgreSQL on Amazon RDS, Aurora, Azure Database for PostgreSQL, Azure HorizonDB, Google Cloud SQL, AlloyDB | No | Yes |
| Patroni clusters and PgBouncer, read next to a PostgreSQL target | No | Yes |

See [Supported PostgreSQL versions](docs/darling/postgresql-targets.md#supported-postgresql-versions).

![Fleet overview: nine servers at a glance, one flagged Critical with live blocking and deadlocks](Screenshots/fleet-overview.jpg)

## Editions

- **Lite** is a single desktop app that monitors your servers remotely, on demand. Nothing is installed on your server. It stores data in local DuckDB and Parquet files.
- **Darling** is a service on Windows or Linux that collects 24/7 into a central PostgreSQL store. The Windows viewer and the web dashboard read that store from any seat.

Both editions can hand an alert to an AI agent that you run, and Lite lets the agent read and report. Darling can also let it change alert settings (mutes, custom alert rules and thresholds). On a server, it can force or unforce a Query Store plan or evict a cached plan. It can recompile a module, create or drop a plan guide, or kill a session. Each of these has its own switch per server, and all are off until you turn them on. Darling records every change. A person can undo alert-setting changes, plan forces and plan guide changes. A plan eviction, a recompile or a session kill cannot be undone. [Agent dispatch](docs/darling-agent-dispatch.md) explains the levels.

The Dashboard edition is deprecated. Existing installs keep working, but we recommend Lite or Darling for new deployments. [Choosing an edition](docs/editions.md) compares all three.

Each release ships these downloads. For Lite, a `Setup.exe` and a portable ZIP. For Darling, the service ZIP (with the viewer inside), an MSI, a Viewer `Setup.exe` for a remote seat, and the Linux and Compose tarballs. The Full Dashboard and its CLI installer ship nothing. Their last builds are in the [v3.2.0 release](https://github.com/erikdarlingdata/PerformanceMonitor/releases/tag/v3.2.0).

Not sure which one? Start with Lite. It is one download, nothing is installed on your server, and data starts to flow in under 5 minutes.

## Quick start: Lite

1. Download [`PerformanceMonitorLite-lite-Setup.exe`](https://github.com/erikdarlingdata/PerformanceMonitor/releases/latest). It is a self-contained build, so you do not install a .NET runtime first.
2. Run the installer. It adds Start Menu and Desktop shortcuts.
3. Start Lite from the Start Menu or the Desktop shortcut.
4. Click **+ Add Server**, enter the connection details, test, and save.
5. Double-click the server in the sidebar to connect.

Data starts to flow within 1 to 5 minutes. The monitoring login needs four server grants: `VIEW SERVER STATE`, `CONNECT ANY DATABASE`, `VIEW ANY DEFINITION` and `ALTER ANY EVENT SESSION`. Without `CONNECT ANY DATABASE`, the per-database collectors skip the databases that the login cannot enter. The full grant block is in [Permissions](docs/permissions.md). If the first connection fails on a certificate error, see [Troubleshooting](docs/troubleshooting.md#lite-symptoms).

Before you upgrade an older install with `Setup.exe`, read the warning in the [Lite guide](docs/lite-guide.md). On versions older than 3.4.0, `Setup.exe` deletes the data in the install directory (see [Upgrading an install older than 3.4.0](docs/lite-guide.md#upgrading-an-install-older-than-340)). The Lite guide also covers the portable ZIP (`PerformanceMonitorLite-<version>.zip`), collectors, storage, and configuration.

## Quick start: Darling

1. Download `PerformanceMonitorDarling-<version>.zip` and `SHA256SUMS.txt` from the [latest release](https://github.com/erikdarlingdata/PerformanceMonitor/releases/latest). Check the zip hash against `SHA256SUMS.txt`. The zip carries its own .NET runtime, so there is nothing to install first.
2. Extract the zip to `C:\Program Files\PerformanceMonitorDarling`. Do not use your Desktop, Downloads, or any folder under `C:\Users\`. The service runs as a virtual account that cannot read a user profile ([why](docs/darling/install.md#step-3-extract-to-a-machine-scoped-path)).
3. Double-click `Install-Darling.cmd` in the install folder. It asks Windows for administrator rights and runs `install-darling.ps1`. You can also run `.\install-darling.ps1` from an elevated PowerShell. It installs the Windows service and creates a **Darling Viewer** shortcut. With no `darling.json` it writes a minimal one, and the service starts with no monitored servers.
4. Wait for the installer to print `Service is ready`. The first start does real work, and the installer waits for it. Then open **Darling Viewer**. It opens on the fleet.
5. Add your first server in the viewer. `darling.json` is only a seed. The service reads it on its first start, so a server added to the file later is ignored ([why](docs/darling/install.md#darlingjson-is-only-a-seed)).
6. The service log is in `%ProgramData%\PerformanceMonitorDarling\logs`.
7. The web dashboard is off after a script install. To turn it on, follow [Turn it on](docs/darling/web-dashboard.md#turn-it-on). On a first install, `.\install-darling.ps1 -WebDashboard` writes a `darling.json` with the dashboard on and a web token. It does nothing when `darling.json` already exists.

[Install Darling](docs/darling/install.md) gives each step with the log line or screen that proves it worked. To upgrade, extract the new zip to a staging folder and run the `upgrade-darling.ps1` in that folder. The script refuses to run from the install folder ([Upgrade](docs/darling/admin.md#upgrade)).

To remove the service, run `uninstall-darling.ps1` from the install folder. The release also has `PerformanceMonitorDarling-<version>.msi`, an alternative to steps 1 to 3 ([Installing with the MSI](docs/darling/install.md#installing-with-the-msi)). For Linux and the web dashboard, read the [Darling quick start](docs/darling-quick-start.md). The [Darling operator guide](Darling/README.md) is the configuration reference.

## Availability Groups

Both editions monitor Availability Groups, and they also cover distributed availability groups. A distributed group joins two availability groups, so each of its two sides is a whole group. Each monitored server that is part of a distributed group records one row per link from its own side. The global primary sees both links, and the forwarder sees its own.

Three alerts watch each link. **Distributed AG Link Disconnected** fires when a link is disconnected. **Distributed AG Link Not Healthy** fires when a link reports NOT_HEALTHY or PARTIALLY_HEALTHY. **Distributed AG Lag** fires when the worst database on a link is behind by the AG lag threshold.

One monitored server judges each distributed group, so a link that two servers both report alerts once. The replicas inside each member group are not read through the link. Add those servers to the monitor, and each one reports its own group from its own connection.

## Documentation

Read these pages as a searchable website at <https://erikdarlingdata.github.io/PerformanceMonitor/>.

| Page | What it covers |
|---|---|
| [Choosing an edition](docs/editions.md) | Lite, Darling, and Dashboard side by side |
| [Features and screenshots](docs/features.md) | What you get, with screenshots |
| [Lite guide](docs/lite-guide.md) | Install, upgrade, where Lite keeps its files, configuration, appearance, collectors |
| [Lite Extended Events sessions](docs/lite-extended-events.md) | The sessions Lite creates on a monitored server, and how to remove them |
| [Darling quick start](docs/darling-quick-start.md) | Install on Windows, Linux notes, web dashboard |
| [Darling operator guide](Darling/README.md) | Darling configuration, permissions, operations |
| [Darling store sizing](docs/darling-store-sizing.md) | Disk, RAM and vCPU for a store host, by number of servers |
| [Back up, restore and move the store](docs/darling-store-backup.md) | Back up a Darling store, restore it, or move it to another machine |
| [Darling guides](docs/darling/README.md) | Install, viewer, web dashboard, MCP, day-to-day admin and command line reference |
| [PostgreSQL target runbook](docs/postgres-first-target-runbook.md) | Point Darling at a PostgreSQL target, with a proof point at each step |
| [Retention Held runbook](docs/retention-hold-runbook.md) | Clear a Retention Held alert |
| [How collection works](docs/how-collection-works.md) | A tour of the collection pipeline, for people who read the code |
| [Documentation index](docs/README.md) | Every page in `docs/`, grouped by audience |
| [Tabs](docs/tabs.md) | What each tab shows |
| [Alerts and notifications](docs/alerts.md) | Alert types, channels, routes, email |
| [Agent dispatch](docs/darling-agent-dispatch.md) | Hand an alert to your own AI agent: levels, the brief and report, undo, the remediation login |
| [Signed webhooks](docs/signed-webhooks.md) | Verify that a generic webhook post came from Darling |
| [Agent job monitoring](docs/agent-job-monitoring.md) | Running SQL Agent jobs and jobs that run longer than expected |
| [MCP server](docs/mcp-server.md) | Setup, the tool list and the Lite investigation tools for AI analysis |
| [Authentication](docs/authentication.md) | Authentication types and credential profiles |
| [Permissions](docs/permissions.md) | Grants for on-premises, Azure, AWS RDS, and Google Cloud SQL. The optional agent remediation login is in [Agent dispatch](docs/darling-agent-dispatch.md#the-remediation-login) |
| [Trust boundaries](docs/trust-boundaries.md) | Each surface that takes outside input, who reaches it, the check that stands there, and what it does not stop |
| [Platform notes](docs/platform-notes.md) | Configuration for AWS RDS, Aurora, Azure, Google Cloud SQL and AlloyDB |
| [Performance impact](docs/performance-impact.md) | Load on monitored servers, and local resources for Lite |
| [Troubleshooting](docs/troubleshooting.md) | Common problems for Lite and Darling |
| [Building from source](docs/building-from-source.md) | Folder structure and build commands |
| [Code map](docs/CODEMAP.md) | Where each part of the code lives and which files to open first, for new contributors |
| [Support and sponsorship](docs/support.md) | Commercial support tiers and sponsorship |
| [Third-party components](docs/third-party-components.md) | Third-party components and their licenses |
| [Changelog](CHANGELOG.md) | Changes in each release |

## Support

Performance Monitor is free and open source under the MIT License, with no features withheld. The tools that it replaces charge thousands of dollars per server per year. A support subscription covers all of your SQL Server instances.

| Tier | Cost per year | Email response | Includes |
|------|---------------|----------------|----------|
| **Supported** | $500 | Within 2 business days | Guaranteed compatibility updates for new SQL Server versions, priority feature requests, a support agreement and invoices, unlimited instances |
| **Priority** | $2,500 | By the next business day | Everything in Supported, plus a quarterly live Q&A session, early access to new features, and direct input on the roadmap |

[Support and sponsorship](docs/support.md) says what support gets you and has the link to buy. You can also [sponsor on GitHub](https://github.com/sponsors/erikdarlingdata).

## Sponsors

<table>
  <tr>
    <td><a href="https://signpath.io"><img src="docs/signpath_logo.svg" alt="SignPath" width="40"></a></td>
    <td>Free code signing on Windows provided by <a href="https://signpath.io">SignPath.io</a>, certificate by <a href="https://signpath.org">SignPath Foundation</a></td>
  </tr>
</table>

## License

Copyright (c) 2026 Darling Data, LLC. Licensed under the MIT License. See [LICENSE](LICENSE) for details.

## Author

Erik Darling: [erikdarling.com](https://erikdarling.com) and [Darling Data, LLC](https://darlingdata.com)

Erik teaches database teams to work with AI agents on their own databases, in a [one-day workshop](https://erikdarling.com/ai-for-database-teams-workshop/), a [video course](https://training.erikdarling.com/work-with-your-databases-the-way-i-do), and [one-on-one for a day](https://erikdarling.com/work-with-me-for-a-day/). He also does [SQL Server performance consulting](https://erikdarling.com/sql-server-performance-consulting/).
