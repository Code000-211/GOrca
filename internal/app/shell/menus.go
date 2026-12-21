package shell

import "context"

// MenuActions binds application menu and system tray items to Shell operations.
type MenuActions struct {
	NewMainWindow func()
	OpenPopout    func()
	OpenSpace     func()
	ShowMain      func()
	Quit          func()
}

// BuildDefaultMenu constructs the standard Orca desktop application menu
// covering all three window roots (index, popout, space).
func BuildDefaultMenu(actions MenuActions) MenuSpec {
	return MenuSpec{
		Items: []MenuItemSpec{
			{
				ID:    "file",
				Label: "File",
				Submenu: []MenuItemSpec{
					{ID: "window.new", Label: "New Window", Accelerator: "CmdOrCtrl+Shift+N", OnClick: actions.NewMainWindow},
					{ID: "window.popout", Label: "Agent Dashboard", Accelerator: "CmdOrCtrl+Shift+D", OnClick: actions.OpenPopout},
					{ID: "window.space", Label: "Open Space", OnClick: actions.OpenSpace},
					{Separator: true},
					{ID: "app.quit", Label: "Quit Orca", Accelerator: "CmdOrCtrl+Q", OnClick: actions.Quit},
				},
			},
		},
	}
}

// BuildDefaultTray constructs the standard system tray icon specification.
func BuildDefaultTray(icon []byte, actions MenuActions) TraySpec {
	return TraySpec{
		Tooltip: "Orca",
		Icon:    icon,
		OnClick: actions.ShowMain,
		Menu: MenuSpec{
			Items: []MenuItemSpec{
				{ID: "tray.show", Label: "Show Orca", OnClick: actions.ShowMain},
				{ID: "tray.popout", Label: "Agent Dashboard", OnClick: actions.OpenPopout},
				{ID: "tray.space", Label: "Open Space", OnClick: actions.OpenSpace},
				{Separator: true},
				{ID: "tray.quit", Label: "Quit Orca", OnClick: actions.Quit},
			},
		},
	}
}

// InstallMenusAndTray applies the default menu and tray specifications using
// the configured DesktopRuntime adapters.
func (s *Shell) InstallMenusAndTray(ctx context.Context, icon []byte) error {
	actions := MenuActions{
		NewMainWindow: func() {
			_, _ = s.Windows().Open(ctx, WindowOptions{
				WindowKey: nextUniqueKey("main"),
				Root:      WindowRootMain,
				Title:     "Orca",
			})
		},
		OpenPopout: func() {
			_, _ = s.Windows().Open(ctx, WindowOptions{
				WindowKey: string(WindowRootPopout),
				Root:      WindowRootPopout,
				Title:     "Orca Agent Dashboard",
			})
		},
		OpenSpace: func() {
			_, _ = s.Windows().Open(ctx, WindowOptions{
				WindowKey: string(WindowRootSpace),
				Root:      WindowRootSpace,
				Title:     "Orca Space Beta",
			})
		},
		ShowMain: func() {
			_ = s.Windows().Focus(string(WindowRootMain))
		},
		Quit: func() {
			if s.runtime != nil {
				s.runtime.Quit()
			}
		},
	}
	if m := s.Menus(); m != nil {
		if err := m.SetApplicationMenu(BuildDefaultMenu(actions)); err != nil {
			return err
		}
	}
	if t := s.Tray(); t != nil {
		if err := t.SetTray(BuildDefaultTray(icon, actions)); err != nil {
			return err
		}
	}
	return nil
}
