package app

import "testing"

func TestStartupModeLabel(t *testing.T) {
	cases := map[string]string{
		"polling": "опрос Telegram",
		"webhook": "вебхук",
		"custom":  "custom",
	}
	for mode, want := range cases {
		if got := startupModeLabel(mode); got != want {
			t.Errorf("startupModeLabel(%q) = %q, want %q", mode, got, want)
		}
	}
}
