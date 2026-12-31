# Settings

## What it does

It edits the app's options, alert limits and delivery channels. It also opens Mute Rules and Notification Routes.

- Lite: `Lite/Windows/SettingsWindow.xaml` and `.xaml.cs`.
- Viewer: `Darling/PerformanceMonitor.Darling.Viewer/SettingsWindow.xaml` and `.xaml.cs`.

## How to get there

- Lite: `SettingsButton` in the sidebar. Viewer: `SettingsSidebarButton`.
- The tab strip is `SettingsTabs`.
- Tabs in both: `CollectionTab`, `AlertRulesTab`, `DeliveryTab`, `MutingTriageTab`, `AccessTab`.
- Lite only: `AnalysisTab`, `ApplicationTab`. Viewer only: `MonitorHealthTab`, `AnalysisReportsTab`, `ViewerTab`.

## How to drive it

- A safe field to change is `AnalysisIntervalBox` (5 to 360). It is on the Analysis tab in both apps.
- Save has no id. Its Name is "Save". There is no Cancel. The button named "Close" leaves without saving.

## What to check

- Save in Lite: the window stays open and shows "Settings saved." The value is in `%LOCALAPPDATA%\PerformanceMonitorLite-Data\config\settings.json`. Passwords, webhook URLs and the PagerDuty key go to Windows Credential Manager.
- Save in the Viewer: the window closes. Alert values go to `config_alert_settings`, delivery values to `config_notification` and service options to `config_service` in PostgreSQL. The Viewer's own options go to `viewer-settings.json` and `viewer-preferences.json` in `%APPDATA%\PerformanceMonitorDarling`.
- Close: open the window again and find the old value. A theme preview goes back too.
- Refused, both apps: type 1 in `AnalysisIntervalBox` and save. The message box says "Analysis interval must be between 5 and 360 minutes." The window stays open on the tab with the bad field.
- Refused does not mean nothing was saved:
  - Lite still writes the other valid settings to `settings.json`.
  - The Viewer has already written its own local files. It writes nothing to PostgreSQL.
- Refused port: `McpPortTextBox` below 1024 with MCP on. The message starts "MCP port must be between 1024 and 65535."
- Viewer with an unreadable store: it says the monitoring settings were left unchanged. A read-only connection saves only the Viewer's own options.
- Empty list: none. This window has no list that a person fills.
- Open again: read the changed box, not only the file.

## Do not press

- Sends a message: `TestEmailButton`, `TestTeamsButton`, `TestSlackButton`, `TestGenericButton`, `TestPagerDutyButton`.
- Contacts the mail server: `ValidateSmtpButton`.
- Replaces or removes a secret: the "Generate key" and "Remove key" buttons, and `NewMcpTokenButton` in Lite.
- Changes collection for every server: `PauseResumeButton`, and "Apply Default to All" in Lite.
- `RestoreAlertDefaultsButton`, unless you are testing it.
- Do not turn on a delivery channel with a real address. A later alert would send to it.
