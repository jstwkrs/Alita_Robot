package connector

import (
	"strings"
	"testing"
	"time"
)

func TestValidateEndpointRequiresBoundTransport(t *testing.T) {
	good, err := validateEndpoint("https://edge.example:8765")
	if err != nil || good != "https://edge.example:8765/v1/envelopes" {
		t.Fatalf("valid endpoint rejected: %q %v", good, err)
	}
	if _, err := validateEndpoint("http://10.0.0.5:8765"); err == nil {
		t.Fatal("non-loopback plain HTTP accepted")
	}
	if _, err := validateEndpoint("https://edge.example:8765/path"); err == nil {
		t.Fatal("endpoint path accepted")
	}
	if _, err := validateEndpoint(""); err == nil {
		t.Fatal("empty endpoint accepted")
	}
}

func TestJournalIdentityIsStableAndOpaque(t *testing.T) {
	when := time.Date(2026, 12, 25, 1, 2, 3, 0, time.UTC)
	first := caseID(-100123, 42, when)
	second := caseID(-100123, 42, when.Add(2*time.Hour))
	if first != second {
		t.Fatalf("same chat/user/day changed case id: %q != %q", first, second)
	}
	if !strings.HasPrefix(first, "am-") || strings.Contains(first, "42") {
		t.Fatalf("case id is not opaque: %q", first)
	}
	other := caseID(-100123, 43, when)
	if first == other {
		t.Fatal("different target reused case id")
	}
	envelope := journalEnvelope("e_test", "discovered", -100123, 42, when, "bot", "spam", "safe evidence", "", "review", "", "")
	if envelope["event_type"] != "alita.moderation.journal" || envelope["source_id"] != "alita.outpost" {
		t.Fatalf("unexpected envelope identity: %#v", envelope)
	}
	data := envelope["data"].(map[string]any)
	journal := data["journal"].(map[string]any)
	if journal["case_id"] != first || journal["actor"] != "bot" || journal["evidence"] != "safe evidence" {
		t.Fatalf("unexpected journal payload: %#v", journal)
	}
}
