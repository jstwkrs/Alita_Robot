//go:build testtools

package i18n

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func readRussianLocale(t *testing.T) map[string]string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "..", "locales", "ru.yml"))
	if err != nil {
		t.Fatalf("read ru.yml: %v", err)
	}
	data, err := parseYAML(raw)
	if err != nil {
		t.Fatalf("parse ru.yml: %v", err)
	}
	out := make(map[string]string, len(data))
	for key, value := range data {
		if text, ok := value.(string); ok {
			out[key] = text
		}
	}
	return out
}

// Russian user-facing templates must read as natural Russian and keep their
// format placeholders. This guards the wording from drifting back to literal
// English calques or developer slang.
func TestRussianLocaleUsesNaturalUserFacingMessages(t *testing.T) {
	locale := readRussianLocale(t)
	forbidden := []string{
		"глупая идея", "Заглушен ", "Тсс...", "ридонли", "блеклист",
		"конфиденс", "Я понимаю только", "Неверный ID", "Неверные данные",
	}
	for key, value := range locale {
		for _, bad := range forbidden {
			if strings.Contains(value, bad) {
				t.Errorf("%s still contains awkward phrase %q", key, bad)
			}
		}
	}
	expected := map[string]string{
		"bans_ban_is_admin":                 "Нельзя забанить администратора.",
		"bans_kick_cannot_kick_admin":       "Нельзя выгнать администратора.",
		"bans_unrestrict_admin_error":       "Нельзя снимать ограничения с администратора.",
		"mutes_mute_message":                "Пользователь %s получил мут.",
		"captcha_invalid_data":              "Проверка капчи устарела. Попробуйте ещё раз.",
		"greetings_welcome_invalid_option":  "Используйте on/off (или yes/no).",
		"blacklists_bl_watcher_tmuted_user": "Пользователь %s получил мут на %s. Причина: %s",
	}
	for key, want := range expected {
		got, ok := locale[key]
		if !ok {
			t.Errorf("%s missing from ru.yml", key)
			continue
		}
		if got != want {
			t.Errorf("%s = %q, want %q", key, got, want)
		}
	}
	for _, key := range []string{
		"bans_unban_unbanned_user", "mutes_tmute_message",
		"blacklists_bl_watcher_banned_user", "blacklists_bl_watcher_tmuted_user",
	} {
		if !strings.Contains(locale[key], "%s") {
			t.Errorf("%s must keep its %%s placeholder", key)
		}
	}
}
