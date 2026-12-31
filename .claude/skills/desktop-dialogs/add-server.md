# Add Server

## What it does

It adds or edits a monitored server.

- Lite: `Lite/Windows/AddServerDialog.xaml` and `.xaml.cs`.
- Viewer: `Darling/PerformanceMonitor.Darling.Viewer/AddServerDialog.xaml` and `.xaml.cs`. It also takes PostgreSQL servers.

## How to get there

- Lite: `AddServerButton` in the sidebar. Viewer: `AddServerSidebarButton`.
- Or open the server list with `ManageServersButton` (Lite) or `ManageServersSidebarButton` (Viewer). Its buttons have no id. Use the Names "Add Server" and "Edit".

## How to drive it

1. **Lite: clear `EnabledCheckBox` first.** With it on, Save connects to the server before it saves.
2. **Viewer: clear `EnabledCheckBox` too.** Save does not connect, but a running service then collects from the new server.
3. Fill `ServerNameBox` with a unique name that does not exist, and `DisplayNameBox`.
4. The Viewer picks the engine with `SqlServerEngineRadio` or `PostgresEngineRadio`.
   - SQL Server: leave `WindowsAuthRadio` selected so no secret is needed.
   - PostgreSQL: the Windows choice is hidden. Fill the user name and password with made-up values.
5. Save is `SaveButton`. Cancel has no id. Its Name is "Cancel".

## What to check

- Save: the dialog closes, and the server is in `ServerPicker` and in `ServersGrid` in the server list.
  - Lite stores it in `%ProgramData%\PerformanceMonitorLite\config\servers.json`. A password goes to Windows Credential Manager.
  - The Viewer stores it in PostgreSQL, `config.config_monitored_servers`. The favorite flag is in `%APPDATA%\PerformanceMonitorDarling\viewer-servers.json`.
- Cancel: the server is in neither list nor store.
- Refused, dialog stays open, message in `StatusText`:
  - Empty `ServerNameBox`: "Server name is required."
  - `SqlAuthRadio` with no user name. The Viewer says "Username is required for SQL Server authentication."
  - `UseProfileRadio` with no profile picked: "Select a credential profile, or choose "Configure credentials on this server"."
  - `MonthlyCostBox` that is not a number of zero or more. The Viewer says "Monthly cost must be a number, zero or more, written like 120 or 120.50. Leave it blank for no cost."
  - Viewer, an address already in the store: "A server with this address (and database / read-only intent) is already monitored. Edit it from Manage Servers instead."
  - Lite checks the same clash with `FindServerIdHolder` and names the server that holds it.
- Lite, a failed connection: a message box titled "Connection Failed", and nothing is saved.
- Empty list: with no credential profiles, `NoProfilesNote` shows under the profile picker.
- Open again: use Edit on the new server and compare each field. A stored password is not shown.

## Do not press

- `TestButton` (Lite). It connects to the server.
- `TestConnectionButton` (Viewer). The service connects to the server.
- `SaveButton` in Lite while `EnabledCheckBox` is on. It connects too.
- "Delete" in the server list. It removes the server.
