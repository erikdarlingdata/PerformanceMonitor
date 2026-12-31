# Notification routes

## What it does

A route sends chosen alerts to its own destinations instead of the ones in Settings. The list window opens the edit dialog.

- Lite: `NotificationRoutesWindow.xaml` and `NotificationRouteEditDialog.xaml` in `Lite/Windows`.
- Viewer: files with the same names in `Darling/PerformanceMonitor.Darling.Viewer`.

## How to get there

- Lite: `SettingsButton`, tab "Delivery" (`DeliveryTab`), `ManageNotificationRoutesButton`.
- Viewer: `SettingsSidebarButton`, then the same tab and button.
- In the list: `RoutesGrid` and `AddRouteButton`. Edit, Toggle, Delete and Close have no id. Use those Names.

## How to drive it

1. Press `AddRouteButton`.
2. Pick the match in `MatchCombo` (Lite) or `FamilyCombo` (Viewer). The exact metric choice turns on `ExactMetricBox`. Put a unique test name there, so no real alert matches the route.
3. Fill `SmtpRecipientsBox` with an address at `example.invalid`.
4. Clear `EnabledCheckBox`, so the route cannot send.
5. Save is `SaveButton`. Cancel has no id. Its Name is "Cancel".

The webhook boxes are `TeamsUrlBox`, `SlackUrlBox`, `GenericUrlBox` and `PagerDutyKeyBox`. In Lite they are password boxes, so UI Automation cannot read them back.

## What to check

- Save: the dialog closes and `RoutesGrid` has a row with your metric name.
  - Lite stores it in DuckDB, `notification_routes`. Webhook destinations go to Windows Credential Manager.
  - The Viewer stores it in PostgreSQL, `config.config_notification_routes`. Webhook destinations are sealed first.
- Cancel: the list has no such row.
- Refused, dialog stays open. Lite shows the message in `ErrorText`, the Viewer in `ValidationText`.
  - Exact metric with an empty `ExactMetricBox`. Lite: "A notification route needs a metric match." Viewer: "Choose a family or enter an exact metric name."
  - Viewer, no destination and no agent level: the message starts "Set at least one destination or the agent channel".
  - `AgentLevelCombo` at "Investigate" and text in `AgentMaxPerHourBox`. Lite: "Requests per hour must be a whole number." The range is 1 to 60 in both apps.
- Empty list: `NoRoutesMessage`. Lite: "No routes yet. Every alert goes to the channels in Settings." Viewer: "No routes yet. Every alert goes to every channel in Settings."
- Open again: close the list and open it. Both apps read the store on each open. Then use Edit. Lite shows dots for a saved webhook. The Viewer leaves the box blank and keeps the stored value.
- A read-only Viewer connection hides the buttons and shows `ReadOnlyBanner`.

## Do not press

- "Delete". It removes the route, and in Lite its saved destinations.
- "Toggle", or the Enabled box in a row, on a route with a real destination. It can start sending.
- The signing key buttons, which replace or remove a key. Lite: `SigningGenerateButton`, `SigningRemoveButton`. Viewer: `SigningKeyButton`, `SigningKeyRemoveButton`.

These windows have no test-send button. The test buttons are on the Delivery tab behind them, so do not press those either.
