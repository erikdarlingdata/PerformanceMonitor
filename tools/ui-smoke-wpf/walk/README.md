# UiWalk

UiWalk looks at the Darling viewer or Lite and saves what it sees. It selects every tab and nested tab, scrolls each page and grid to the bottom, and saves full-window screenshots. Next to each screenshot it writes a JSON file that lists every visible element. At the end it writes one `report.md` that flags layout problems.

It is a single exe. It needs no SDK, and it takes everything from the command line. It runs on a Windows machine with an interactive desktop.

## Get the exe

CI builds the exe on every run of the WPF smoke workflow. Download it from the `ui-walk-exe` artifact of a successful run:

```
gh run download <run id> -R erikdarlingdata/PerformanceMonitor -n ui-walk-exe -D UiWalk
```

The same run has the frames it made, in the `ui-walk` artifact.

To build the exe yourself, you need the .NET SDK pinned in `global.json`. Run this from the repository root:

```
dotnet publish tools/ui-smoke-wpf/walk/UiWalk.csproj -c Release -r win-x64 --self-contained -p:PublishSingleFile=true -o UiWalk
```

The exe is `UiWalk/UiWalk.exe`.

## Run it

Walk the viewer. The arguments after `--args` go to the viewer unchanged:

```
UiWalk.exe --app viewer --exe "C:\Program Files\PerformanceMonitorDarling\PerformanceMonitor.Darling.Viewer.exe" --out C:\walk\viewer
```

Walk Lite and name the servers:

```
UiWalk.exe --app lite --exe "C:\Tools\Lite\PerformanceMonitorLite.exe" --servers "Server A,Server B" --out C:\walk\lite
```

Walk an app that is already running. UiWalk leaves it running when it ends:

```
UiWalk.exe --app viewer --attach 4242 --out C:\walk\viewer
```

### Options

| Option | Meaning |
| --- | --- |
| `--app viewer` or `--app lite` | Which app is walked. Required. |
| `--exe <path>` | Start this exe. UiWalk closes it when the walk ends. |
| `--args "<text>"` | The command line that UiWalk passes to the exe. |
| `--attach <pid>` | Walk the running process with this id. Give either `--exe` or `--attach`, not both. |
| `--out <dir>` | The only folder that UiWalk writes to. Required. |
| `--sizes <list>` | Comma list of `max` or `WxH`. The default is `max,1280x800`. |
| `--servers <list>` | Comma list of server names. A name matches exactly first, then as part of a name. The default is every server in the list. The list scrolls and shows only the rows it has drawn, so UiWalk scrolls it through its range to read every row, then back to the top, and the report states the rows read on the first read and after the full read beside the count in the viewer's sidebar label. |
| `--max-servers <N>` | Walk at most N servers. |
| `--tabs <list>` | Comma list of text pieces. UiWalk captures a tab only when its path contains one of them. A path reads like `Queries > Top Queries by Duration`. |
| `--settle-ms <N>` | The pause between two reads of the layout. The default is 800. |
| `--max-minutes <N>` | Stop cleanly after N minutes and list the screens that were not reached. A value of 0 or less means no limit, which is also the default. |

The exit code is 0 when the walk saved frames. It is 1 when it saved none or failed, and 2 when the command line is wrong.

### Sizes

`max` maximizes the window. `WxH` restores the window and sets that size. The work area is the screen without the taskbar. If it is smaller than the size you asked for, UiWalk uses the largest size that fits and says so in the report. Every frame records the real screen size and the real window size.

## What it saves

```
<out>/report.md
<out>/<size>/<server>/<nn>-<tab path>/top.png
<out>/<size>/<server>/<nn>-<tab path>/top.json
<out>/<size>/<server>/<nn>-<tab path>/s1-01.png
<out>/<size>/<server>/<nn>-<tab path>/s1-01.json
```

`top` is the tab as it first shows. `s1-01` is the first scrolled frame of the first scrollable page or grid in the tab. The server list stands beside every tab, so its scrolled frames are saved only with the first tab of each size.

Before it saves a frame, UiWalk reads the rectangles of the visible elements until two reads in a row match. If they never match, the frame is saved anyway and the report says the layout was still moving.

UiWalk scrolls in steps of 90 percent of the viewport. Each frame must overlap the one before it by about a tenth of the viewport. The JSON of a scrolled frame states the overlap that was measured from the positions the control reported. A tab has at most 6 scrollable areas. An area has at most 25 scrolled frames, plus one frame of the bottom when the cap stopped the steps before the end. That last frame says where the steps stopped, so the part between is not framed.

Each JSON file has the screen size, the window rectangle, the findings for that frame, and one entry for every visible element. Each entry has the control type, the AutomationId, the class name, the name, and the rectangle. A frame records at most 3000 elements.

## Coverage

The report opens with a table of tab views and frames for every server at every size. The main window's tabs (Overview, Alert History and the rest) are the same fleet-level pages whichever server is open, so the walk visits them once per size, with the first server it opens at that size. Each later server of that size gets only its own tab. The Main window tabs column says which: `walked here` for the first server, `walked with <server>` for a later one, and `not applicable` where no server was opened. A later server's row therefore has fewer tab views than the first one's. Lite keeps a server's own tab (Blocking, CPU, Queries and the rest) apart from the main window's tabs, and it adds that tab some time after the server is opened. UiWalk waits up to a minute for it. Each of these gets a line that starts with `WARNING:` under the table:

* A server and size whose own tab never opened.
* A server that was not walked at a size.
* A pair that saved no frames.
* A walk that stopped at `--max-minutes`, including one that ran out of time inside its last server.
* A size where no server row was found. The walk then covers the window as it stands, under the server name `no-server`.
* A `--servers` name that matched no row in the server list.
* A server list read that ended before its last row: the step limit, the walk's time, a read that failed, or a list that does not scroll while the sidebar states more rows than were read.

The Server tab column says how the tab came up:

* `opened`: the tab was not in the strip before Enter and it appeared afterwards.
* `already open`: the tab was in the strip before Enter, as it is at the second size, so its being there proves nothing about this Enter.
* `never opened`: the tab did not appear within a minute, or the time set by `--max-minutes` ran out first.
* `not applicable`: no server row was found, so there was no tab to wait for.

When a server's walk starts, the report's Notes list the tab names that the top strip shows at that moment. The walk reads a strip's tabs again before every step and takes the first tab it has not visited, by name (two tabs with one name count as two), so a tab that appears anywhere in the strip while the walk runs is visited exactly once.

A server's folder under the size folder is its name with other characters turned into `_`. When two servers of one run give the same folder name, the later one gets `-2`, then `-3`, and so on.

## What the report flags

The checks are plain geometry on the rectangles that UI Automation reports. A flag is a place to look. It is not proof of a defect.

* Cut off by the parent. An element is flagged when it reaches more than 2 pixels past the edge of its parent. Parents that scroll their content or frame it are skipped, because their children are clipped on purpose. The skipped parents are the controls with a control type of List, DataGrid, Table, Tree, TabItem, Tab, Window, TitleBar or Header, the controls with a class of ScrollViewer, DataGrid, ListBox, ListView, TreeView, DataGridRowsPresenter, VirtualizingStackPanel, DataGridColumnHeadersPresenter, DataGridCellsPresenter or DataGridRow, and tooltips and popups. A child that lies wholly outside its parent is not flagged: it is a row WPF recycled while the elements were read, before its rectangles settled. A child that overlaps its parent and reaches past it is read a second time from the live element when the frame is analysed, and is flagged only if it still reaches past the parent. A control laid out entirely outside its panel is therefore not caught by this check, because WPF recycles virtualized rows during a scroll and a read of such a row is stale.
* Charts in one row with different heights. A chart is an element at least 80 by 40 pixels whose class name contains `plot` or `chart`. Two charts are in one row when they sit side by side and overlap vertically by at least half the height of the shorter one. A row is flagged when its tallest chart is more than 4 pixels taller than its shortest.
* The tallest band that no element covers. UiWalk looks at the vertical axis of the window. Only elements with no visible children count, and an unnamed panel with no AutomationId counts for nothing. A band is flagged when it is at least 15 percent of the window height and the frame's pixels in it are nearly one colour (at least 99.5 percent of a grid of samples every 3 pixels within 8 levels of the commonest colour). The ScottPlot charts show no elements to UI Automation, so the pixel test keeps a band with a chart in it from being flagged. The Dead band column of the Frames table holds the height of the flagged band, or 0.

A tooltip or popup is skipped because it is sized to its text and floats over the window. A parent counts as one when its control type is ToolTip or its class name contains `ToolTip` or `Popup`.

The cut-off check compares an element with what the user can see of its parent: the parent is clipped to the window and to every ancestor that is a real viewport (a ScrollViewer, DataGrid, ListBox, ListView or TreeView, or the DataGrid rows presenter, or any element whose control type is List, DataGrid, Table or Tree), never to a tab item, a data grid row or any header, whose rectangles are sized to themselves or to a tab header and not to what shows. A parent with nothing left on screen is skipped, and on a side where the window or a viewport cuts the parent's own edge nothing is judged. Everywhere else the child is measured against the whole parent, so the amount is the real overflow. So a cell below a grid's last visible row, or past the window's edge, is not flagged, and a visible cell that cuts its own text still is.

Before UiWalk saves a tab's top frame it waits, for up to 30 seconds, while any visible Text on the page starts with "Loading" (ignoring case). A page that has loaded adds no time. When the wait runs out the frame is saved anyway, its row in the Frames table and the Notes say it was saved while the page still read Loading, and the summary counts those frames. `--max-minutes` still ends the wait.

The report also lists unexpected windows, servers it failed to open, tabs it skipped, and the point where `--max-minutes` stopped it.

## What it did not reach

The log and the report's Not reached section list each planned tab that the walk did not finish, by size and server, with counts. The GitHub job summary gets the same list when `GITHUB_STEP_SUMMARY` is set, and a GitHub Actions run also gets a warning with the counts. The exit code does not change. When nothing is missing, one line says that every planned screen was reached.

* A server or size whose walk never began shows as `not started`, because its tabs were never read.
* A tab that was not opened can have nested tabs. They are listed only when the same run walked that server at another size, so the count says `at least`.
* A tab whose screenshot failed or whose scrolled frames were cut short counts as not reached.

## What it touches

UiWalk writes only to the `--out` folder. It sends nothing over the network. It does not write to the app's data, its settings, or any monitored server.

In the app, UiWalk does only these things:

* It selects tab items and list rows, and it scrolls.
* It presses Enter once on a server row that it selected, to open that server. It does this only after it checks that the keyboard focus is on the server list or on a row in it.
* It invokes the controls in one list in the code, `Walker.AllowedInvokeIds`. The list holds `SidebarToggleButton`, which opens the sidebar when the window is narrow.
* If a window that it did not expect opens, it brings that window to the front and presses Escape once, and notes the window in the report. When the window cannot be brought to the front, it sends no Escape and notes that it left the window alone.
* It resizes, moves and maximizes the main window for each size. With `--attach`, the window stays in the state of the last size when the walk ends.
* It moves the mouse pointer once for each window size, to the main window's title bar about 40 percent across, away from its buttons. A chart under the pointer shows a hover tooltip and a crosshair in every frame, and the pointer starts at the middle of the screen. This is a move only. The pointer never presses a button.

It never clicks, presses another button, toggles a check box, types text, or opens a context menu. The viewer has controls that act on monitored servers, so add to the invoke list only a control that moves around the window.

The app itself still does what it normally does when it starts and when it opens a server. If the app reads from a monitored server when it opens that server, it does that during the walk too.

## Privacy

Screenshots and JSON files show whatever the app shows. That includes server names, query text, and login names. Keep the output folder on the machine where you ran the tool, and review it before you share any of it.

## Remote Desktop

When you run UiWalk in a Remote Desktop session, keep the session window open and not minimized. A minimized session stops rendering, so every screenshot comes out blank or black. The report notes each frame that it failed to capture.

Also leave the mouse and keyboard alone during the walk. UiWalk sends Enter and Escape to the foreground window, and a click of yours can move the focus. A move of the pointer puts a hover back over a chart.

## Server groups

In the viewer, a row for a tag group looks like a server row in the automation tree. UiWalk treats a row as a group when its text has a count in brackets, such as `(3)`, and skips it. Groups that are collapsed hide the servers inside them. Open the groups first, or name the servers with `--servers`.
