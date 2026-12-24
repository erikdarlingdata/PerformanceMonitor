# Excluded databases

## What it does

It picks the databases that per-database collectors skip on one server. The button "Databases for XE Sessions" opens the same dialog for another list.

- Lite: `Lite/Windows/ExcludedDatabasesDialog.xaml` and `.xaml.cs`.
- Viewer: files with the same names in `Darling/PerformanceMonitor.Darling.Viewer`.

## How to get there

1. Open the server list: `ManageServersButton` (Lite) or `ManageServersSidebarButton` (Viewer).
2. Select a row in `ServersGrid`. With no row selected, Lite's button does nothing.
3. Press the button named "Excluded Databases". It has no id. The row's right-click menu has the same item.

**Lite connects to the monitored server as soon as this dialog opens**, to read its database names. Open it only for a throwaway server. The Viewer reads the names from PostgreSQL and never connects.

## How to drive it

- The list is `DatabasesItemsControl`. Each row holds a check box. The row's Name is the database name, and the check box has no id. Use the Toggle pattern.
- Viewer only: type a name in `ManualAddBox` and press the button named "Add".
- Save has no id in Lite, so use the Name "Save". In the Viewer it is `SaveButton`.
- Cancel has no id in either app. Its Name is "Cancel".

## What to check

- Wait for `StatusText` to show the counts before you touch anything. While it loads, it says "Loading".
- Save: the dialog closes.
  - Lite stores the list in `%ProgramData%\PerformanceMonitorLite\config\servers.json`, on the server's `ExcludedDatabases`.
  - The Viewer stores it in PostgreSQL, `config.config_monitored_servers`, column `excluded_databases`.
- Cancel: open the dialog again. The boxes are as they were.
- Refused:
  - The Viewer refuses a save before the list has loaded: "The database list is still loading, so nothing was saved. Press Save again when it is shown."
  - The Viewer refuses when the stored list changed after the dialog read it: the message starts "Another person or tool changed or removed this server".
  - Lite checks no value. A failed file write shows a box titled "Save Failed".
- Lite, a server it cannot reach: `StatusText` says the server "can't be reached". Press Cancel here. Save writes an empty list over the stored one.
- Empty list:
  - Viewer: `StatusText` starts "No collected databases for this server yet."
  - Lite has no special text. It shows a count of 0.
- Open again: the boxes you ticked are still ticked. A name the server no longer has shows "(missing)" in Lite. A name not collected yet shows "(not collected)" in the Viewer.

## Do not press

- "Excluded Databases" or "Databases for XE Sessions" in Lite for a real server. Opening the dialog connects.
- "Save" in Lite after a failed load, unless the stored list can be lost.
- "Delete" in the server list. It removes the server.
