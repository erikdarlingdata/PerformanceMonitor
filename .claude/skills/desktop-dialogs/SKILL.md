---
name: desktop-dialogs
description: Use when changing or testing the Settings, Add Server, Mute Rules, Notification Routes or Excluded Databases dialog in Lite or the Darling Viewer.
---

# Testing a desktop dialog

Each file says how to reach the dialog, how to drive it, what to check, and what not to press.

| Dialog | File | Driven in CI |
| --- | --- | --- |
| Settings | `settings.md` | No. Opened only. |
| Add Server | `add-server.md` | No |
| Mute rules | `mute-rules.md` | Yes, both apps |
| Notification routes | `notification-routes.md` | No. Opened only. |
| Excluded databases | `excluded-databases.md` | No |

Only the mute rule steps are proved by a run. The other files come from reading the code. If a step there is wrong, fix the file.

## Run the check

Push your branch, then run the smoke without the two long UiWalk steps:

```
gh workflow run wpf-smoke.yml --repo erikdarlingdata/PerformanceMonitor --ref <branch> -f skip_ui_walk=true
```

- The walks are `LiteWalkTests.cs` and `ViewerWalkTests.cs` in `tools/ui-smoke-wpf`. The shared helpers are in `WalkBase.cs`.
- Read the job log for the `ok:` lines of your steps. A green run alone does not show that your steps ran.
- Look at the pictures in the `wpf-smoke` artifact.

## Rules

- A screenshot of an open dialog is not proof. Show the action and the result it caused. Check the stored value or a second open, not only the screen.
- First confirm that you are driving the build you just made. The walk prints `starting <exe>`.
- When you cannot reach a state, name it and say what blocks it.
- Lite has no data folder override. It always uses `%LOCALAPPDATA%\PerformanceMonitorLite-Data`, and its server list is in `%ProgramData%\PerformanceMonitorLite\config`. Drive it only on a CI runner or a throwaway machine, never where someone uses Lite.
- `LiteSeedGuard` refuses a data folder that already exists unless `CI` is set. Never set `CI` by hand to get past it.
- The Viewer and the service read the config that `DARLING_CONFIG` names. Point it at a throwaway file, and check that before you save anything.
- `DARLING_CONFIG` does not move the Viewer's own files. Those stay in `%APPDATA%\PerformanceMonitorDarling`.
- Use UI Automation patterns (Invoke, Value, Toggle, Select). Synthetic mouse clicks do not work on a background window.

## Finding controls

- An `x:Name` is the control's AutomationId. A control with no id is found by its Name, which is its text without the `_`.
- Ids repeat between windows (`SaveButton`, `StatusText`, `RulesGrid`). Search inside the dialog, not from the desktop.
- A message box is its own window. Find it by its title, then press its button by Name.
- Settings creates a tab's controls when the tab is selected, so select the tab first.
- A narrow main window can hide the sidebar. Press `SidebarToggleButton` first.

## Add a dialog

1. Read the XAML and the save handler in both apps.
2. Write one file here with the same five sections as the others, and add it to the table.
3. To prove it, add steps to the two walks. Put the shared part in `WalkBase.cs`, as `DriveMuteRules` does.
4. If a control has no id and its Name is not enough, add `AutomationProperties.AutomationId` in both apps.
5. Use one unique text for the cancelled entry and another for the saved one. Then a second open proves both.
