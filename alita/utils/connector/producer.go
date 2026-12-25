// Package connector emits a bounded, optional telemetry stream to the
// existing Synapse Connector v1 receiver. It never stores credentials in logs
// or payloads and never performs moderation actions.
package connector

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	log "github.com/sirupsen/logrus"

	"github.com/divkix/Alita_Robot/alita/config"
	"github.com/divkix/Alita_Robot/alita/db"
	"github.com/divkix/Alita_Robot/alita/db/models"
	"github.com/divkix/Alita_Robot/alita/modules"
	"github.com/divkix/Alita_Robot/alita/utils/jobs"
)

const (
	sourceID        = "alita.outpost"
	projectID       = "alita"
	serviceID       = "moderation"
	componentID     = "bot"
	instanceID      = "outpost"
	jobName         = "connectorTelemetry"
	pollInterval    = 30 * time.Second
	maxInitialRows  = 10
	maxModeration   = 50
	maxReports      = 50
	maxReportStates = 500
)

type Producer struct {
	cfg          *config.Config
	endpoint     string
	client       *http.Client
	tokenEnv     string
	mu           sync.Mutex
	initialized  bool
	lastModID    int64
	lastWarnID   int64
	reportStates map[int64]string
}

// Register validates the optional producer configuration and registers its
// periodic job in the existing Alita job scheduler.
func Register(cfg *config.Config) *Producer {
	if cfg == nil || !cfg.ConnectorEnable {
		return nil
	}
	endpoint, err := validateEndpoint(cfg.ConnectorEndpoint)
	if err != nil {
		log.Warnf("[Connector] disabled: %v", err)
		return nil
	}
	producer := &Producer{
		cfg:          cfg,
		endpoint:     endpoint,
		tokenEnv:     cfg.ConnectorTokenEnv,
		client:       &http.Client{Timeout: 4 * time.Second, Transport: &http.Transport{Proxy: nil}},
		reportStates: make(map[int64]string),
	}
	if producer.tokenEnv == "" {
		producer.tokenEnv = "ALITA_CONNECTOR_TOKEN"
	}
	jobs.Register(jobName, pollInterval, producer.tick)
	return producer
}

func validateEndpoint(raw string) (string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "", errors.New("ALITA_CONNECTOR_URL is empty")
	}
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return "", errors.New("ALITA_CONNECTOR_URL is invalid")
	}
	if parsed.Scheme != "https" && parsed.Scheme != "http" {
		return "", errors.New("ALITA_CONNECTOR_URL must use https (or loopback http)")
	}
	if parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" || (parsed.Path != "" && parsed.Path != "/") {
		return "", errors.New("ALITA_CONNECTOR_URL has unsupported components")
	}
	if parsed.Scheme == "http" {
		host := parsed.Hostname()
		if host != "localhost" && host != "127.0.0.1" && host != "::1" {
			return "", errors.New("ALITA_CONNECTOR_URL must use https for non-loopback hosts")
		}
	}
	return strings.TrimRight(raw, "/") + "/v1/envelopes", nil
}

func (p *Producer) tick(ctx context.Context) error {
	if p == nil || p.cfg == nil || !p.cfg.ConnectorEnable {
		return nil
	}
	token, err := p.token()
	if err != nil {
		return err
	}
	envelopes := make([]map[string]any, 0, 32)
	now := time.Now().UTC()
	status := "UP"
	if db.DB == nil {
		status = "DEGRADED"
	} else {
		sqlDB, errDB := db.DB.DB()
		if errDB != nil {
			status = "DEGRADED"
		} else if errPing := sqlDB.PingContext(ctx); errPing != nil {
			status = "DEGRADED"
		}
	}
	mode := "polling"
	if p.cfg.UseWebhooks {
		mode = "webhook"
	}
	envelopes = append(envelopes,
		p.envelope("heartbeat", nil, nil, map[string]any{"status": status, "mode": mode}, now),
		p.envelope("capabilities", nil, nil, map[string]any{"capabilities": capabilities(), "mode": mode}, now.Add(time.Millisecond)),
	)
	metricEnvelopes, errMetrics := p.metricEnvelopes(ctx, now)
	if errMetrics != nil {
		log.WithError(errMetrics).Debug("[Connector] metrics snapshot unavailable; preserving last known state")
	} else {
		envelopes = append(envelopes, metricEnvelopes...)
	}
	// Send heartbeat/metrics first; journal rows are only marked as sent after
	// the connector has acknowledged their events.
	if err := p.sendAll(ctx, token, envelopes); err != nil {
		return err
	}
	return p.sendJournal(ctx, token)
}

func (p *Producer) token() (string, error) {
	value := strings.TrimSpace(os.Getenv(p.tokenEnv))
	if value == "" || strings.ContainsAny(value, "\r\n") {
		return "", errors.New("connector credential is missing or invalid")
	}
	return value, nil
}

func capabilities() []string {
	seen := map[string]bool{}
	out := []string{"events", "heartbeat", "moderation.journal", "connector"}
	for _, name := range modules.EnabledModules() {
		token := moduleToken(name)
		if token != "" && !seen[token] {
			seen[token] = true
			out = append(out, token)
		}
		if len(out) >= 60 {
			break
		}
	}
	return out
}

func moduleToken(name string) string {
	var b strings.Builder
	for _, r := range strings.ToLower(strings.TrimSpace(name)) {
		switch {
		case r >= 'a' && r <= 'z', r >= '0' && r <= '9', r == '_', r == '.', r == '-':
			b.WriteRune(r)
		default:
			b.WriteByte('-')
		}
	}
	token := strings.Trim(b.String(), "-.")
	if token == "" || token[0] < 'a' || token[0] > 'z' {
		return ""
	}
	if len(token) > 64 {
		token = token[:64]
	}
	return token
}

func (p *Producer) envelope(kind string, eventID, eventType *string, data map[string]any, observed time.Time) map[string]any {
	value := map[string]any{
		"version":      1,
		"kind":         kind,
		"source_id":    sourceID,
		"project_id":   projectID,
		"service_id":   serviceID,
		"component_id": componentID,
		"instance_id":  instanceID,
		"observed_at":  observed.UTC().Format("2006-01-02T15:04:05.000Z"),
		"data":         data,
	}
	if eventType != nil && eventID != nil {
		value["event_id"] = *eventID
		value["event_type"] = *eventType
	}
	return value
}

func (p *Producer) metricEnvelopes(ctx context.Context, now time.Time) ([]map[string]any, error) {
	metrics := make(map[string]float64)
	families, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		return nil, fmt.Errorf("gather prometheus: %w", err)
	}
	for _, family := range families {
		switch family.GetName() {
		case "alita_updates_processed_total":
			metrics["updates.processed"] = familySum(family)
		case "alita_handler_errors_total", "alita_telegram_api_errors_total":
			metrics["errors.total"] += familySum(family)
		case "alita_automessage_sent_total":
			metrics["automessages.sent"] = familySum(family)
		case "alita_automessage_missed_total":
			metrics["automessages.missed"] = familySum(family)
		case "alita_automessage_errors_total":
			metrics["automessages.errors"] = familySum(family)
		case "alita_greeting_sent_total":
			metrics["greetings.sent"] = familySum(family)
		case "alita_greeting_errors_total":
			metrics["greetings.errors"] = familySum(family)
		}
	}
	for _, name := range []string{"updates.processed", "errors.total", "automessages.sent",
		"automessages.missed", "automessages.errors", "greetings.sent", "greetings.errors"} {
		if _, ok := metrics[name]; !ok {
			metrics[name] = 0
		}
	}
	if db.DB != nil {
		var total, auto, admin int64
		if err := db.DB.WithContext(ctx).Model(&models.ModerationEvent{}).Count(&total).Error; err != nil {
			return nil, err
		}
		if err := db.DB.WithContext(ctx).Model(&models.ModerationEvent{}).Where("actor_id <= 0").Count(&auto).Error; err != nil {
			return nil, err
		}
		if err := db.DB.WithContext(ctx).Model(&models.ModerationEvent{}).Where("actor_id > 0").Count(&admin).Error; err != nil {
			return nil, err
		}
		metrics["moderation.total"] = float64(total)
		metrics["moderation.auto"] = float64(auto)
		metrics["moderation.admin"] = float64(admin)
		var reportsTotal, reportsOpen int64
		if err := db.DB.WithContext(ctx).Model(&models.Report{}).Count(&reportsTotal).Error; err != nil {
			return nil, err
		}
		if err := db.DB.WithContext(ctx).Model(&models.Report{}).Where("status = ?", models.ReportStatusOpen).Count(&reportsOpen).Error; err != nil {
			return nil, err
		}
		metrics["reports.total"] = float64(reportsTotal)
		metrics["reports.open"] = float64(reportsOpen)
		if p.hasTable(&models.RecurringMessage{}) {
			var schedules int64
			if err := db.DB.WithContext(ctx).Model(&models.RecurringMessage{}).Where("enabled = ?", true).Count(&schedules).Error; err != nil {
				return nil, err
			}
			metrics["automessages.schedules"] = float64(schedules)
			var nextRun sql.NullTime
			if err := db.DB.WithContext(ctx).Model(&models.RecurringMessage{}).Where("enabled = ?", true).
				Select("MIN(next_run_at)").Scan(&nextRun).Error; err == nil && nextRun.Valid {
				metrics["automessages.next_run"] = float64(nextRun.Time.Unix())
			}
		}
	}
	keys := []string{"updates.processed", "errors.total", "moderation.total", "moderation.auto",
		"moderation.admin", "reports.total", "reports.open", "automessages.schedules",
		"automessages.next_run", "automessages.sent", "automessages.missed", "automessages.errors",
		"greetings.sent", "greetings.errors"}
	out := make([]map[string]any, 0, len(keys))
	for index, name := range keys {
		value, ok := metrics[name]
		if !ok {
			continue
		}
		eventID := fmt.Sprintf("e_alita_%s_%d_%d", strings.ReplaceAll(name, ".", "_"), now.UnixMilli(), index)
		eventType := "alita." + name
		out = append(out, p.envelope("event", &eventID, &eventType,
			map[string]any{"status": "UP", "profile": name, "value": value}, now.Add(time.Duration(index+2)*time.Millisecond)))
	}
	return out, nil
}

func familySum(family *dto.MetricFamily) float64 {
	var total float64
	for _, metric := range family.GetMetric() {
		switch {
		case metric.GetCounter() != nil:
			total += metric.GetCounter().GetValue()
		case metric.GetGauge() != nil:
			total += metric.GetGauge().GetValue()
		case metric.GetUntyped() != nil:
			total += metric.GetUntyped().GetValue()
		}
	}
	return total
}

func (p *Producer) sendJournal(ctx context.Context, token string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if db.DB == nil {
		return nil
	}
	since := time.Now().UTC().Add(-7 * 24 * time.Hour)
	if !p.initialized {
		var events []models.ModerationEvent
		if err := db.DB.WithContext(ctx).Where("created_at >= ?", since).
			Order("created_at DESC, id DESC").Limit(maxInitialRows).Find(&events).Error; err != nil {
			return err
		}
		for _, event := range events {
			if err := p.deliverModeration(ctx, token, event); err != nil {
				return err
			}
			if event.ID > p.lastModID {
				p.lastModID = event.ID
			}
		}
		var reports []models.Report
		if err := db.DB.WithContext(ctx).Where("updated_at >= ?", since).
			Order("updated_at DESC, id DESC").Limit(maxInitialRows).Find(&reports).Error; err != nil {
			return err
		}
		for _, report := range reports {
			if err := p.deliverReport(ctx, token, report, false); err != nil {
				return err
			}
			p.reportStates[report.ID] = report.Status
		}
		if p.hasTable(&models.WarnEntry{}) {
			var warns []models.WarnEntry
			if err := db.DB.WithContext(ctx).Where("warned_at >= ?", since).
				Order("warned_at DESC, id DESC").Limit(maxInitialRows).Find(&warns).Error; err != nil {
				return err
			}
			for _, warn := range warns {
				if err := p.deliverWarn(ctx, token, warn); err != nil {
					return err
				}
				if int64(warn.ID) > p.lastWarnID {
					p.lastWarnID = int64(warn.ID)
				}
			}
		}
		p.initialized = true
		return nil
	}
	var events []models.ModerationEvent
	if err := db.DB.WithContext(ctx).Where("id > ? AND created_at >= ?", p.lastModID, since).
		Order("id ASC").Limit(maxModeration).Find(&events).Error; err != nil {
		return err
	}
	for _, event := range events {
		if err := p.deliverModeration(ctx, token, event); err != nil {
			return err
		}
		p.lastModID = event.ID
	}
	var reports []models.Report
	if err := db.DB.WithContext(ctx).Where("updated_at >= ?", since).
		Order("updated_at DESC, id DESC").Limit(maxReports).Find(&reports).Error; err != nil {
		return err
	}
	for _, report := range reports {
		previous, seen := p.reportStates[report.ID]
		if seen && previous == report.Status {
			continue
		}
		if err := p.deliverReport(ctx, token, report, seen); err != nil {
			return err
		}
		p.reportStates[report.ID] = report.Status
	}
	if p.hasTable(&models.WarnEntry{}) {
		var warns []models.WarnEntry
		if err := db.DB.WithContext(ctx).Where("id > ? AND warned_at >= ?", p.lastWarnID, since).
			Order("id ASC").Limit(maxModeration).Find(&warns).Error; err != nil {
			return err
		}
		for _, warn := range warns {
			if err := p.deliverWarn(ctx, token, warn); err != nil {
				return err
			}
			p.lastWarnID = int64(warn.ID)
		}
	}
	if len(p.reportStates) > maxReportStates {
		pruned := make(map[int64]string, maxReportStates/2)
		for id, status := range p.reportStates {
			if len(pruned) >= maxReportStates/2 {
				break
			}
			pruned[id] = status
		}
		p.reportStates = pruned
	}
	return nil
}

func caseID(chatID, targetID int64, when time.Time) string {
	raw := fmt.Sprintf("%d:%d:%s", chatID, targetID, when.UTC().Format("20060102"))
	sum := sha256.Sum256([]byte(raw))
	return "am-" + hex.EncodeToString(sum[:6])
}

func journalEnvelope(eventID, stage string, chatID, targetID int64, when time.Time, actor, category, evidence string,
	action, recommendation, decision, result string) map[string]any {
	journal := map[string]any{
		"stage":    stage,
		"case_id":  caseID(chatID, targetID, when),
		"actor":    actor,
		"category": category,
		"evidence": evidence,
	}
	if action != "" {
		journal["action"] = action
	}
	if recommendation != "" {
		journal["recommendation"] = recommendation
	}
	if decision != "" {
		journal["decision"] = decision
	}
	if result != "" {
		journal["result"] = result
	}
	eventType := "alita.moderation.journal"
	return map[string]any{
		"version": 1, "kind": "event", "source_id": sourceID,
		"project_id": projectID, "service_id": serviceID, "component_id": componentID, "instance_id": instanceID,
		"observed_at": time.Now().UTC().Format("2006-01-02T15:04:05.000Z"),
		"event_id":    eventID, "event_type": eventType,
		"data": map[string]any{"status": "UP", "journal": journal},
	}
}

func (p *Producer) deliverModeration(ctx context.Context, token string, event models.ModerationEvent) error {
	action := event.Action
	if action != models.ModerationActionBan && action != models.ModerationActionKick &&
		action != models.ModerationActionMute && action != models.ModerationActionUnban {
		action = "none"
	}
	actor := "admin"
	decision := "admin_" + action
	if event.ActorId <= 0 {
		actor = "bot"
		decision = "auto_" + action
	}
	evidence := "действие модерации"
	if actor == "bot" {
		evidence = "автоматическое действие"
	} else {
		evidence = "решение администратора"
	}
	prefix := fmt.Sprintf("e_alita_mod_%d", event.ID)
	envelopes := []map[string]any{
		journalEnvelope(prefix+"_decided", "decided", event.ChatId, event.TargetUserId, event.CreatedAt, actor,
			"moderation", evidence, action, "", decision, ""),
		journalEnvelope(prefix+"_executed", "executed", event.ChatId, event.TargetUserId, event.CreatedAt, actor,
			"moderation", evidence, action, "", "", "success"),
		journalEnvelope(prefix+"_result", "result", event.ChatId, event.TargetUserId, event.CreatedAt, actor,
			"moderation", evidence, action, "", "", "success"),
	}
	return p.sendAll(ctx, token, envelopes)
}

func (p *Producer) hasTable(model any) bool {
	if db.DB == nil {
		return false
	}
	return db.DB.Migrator().HasTable(model)
}

func (p *Producer) deliverWarn(ctx context.Context, token string, warn models.WarnEntry) error {
	if warn.WarnedAt == nil {
		return nil
	}
	actor := "admin"
	decision := "admin_warn"
	if warn.WarnedBy <= 0 {
		actor = "bot"
		decision = "auto_warn"
	}
	prefix := fmt.Sprintf("e_alita_warn_%d", warn.ID)
	when := *warn.WarnedAt
	evidence := "предупреждение участника"
	envelopes := []map[string]any{
		journalEnvelope(prefix+"_decided", "decided", warn.ChatId, warn.UserId, when, actor,
			"moderation", evidence, "warn", "", decision, ""),
		journalEnvelope(prefix+"_executed", "executed", warn.ChatId, warn.UserId, when, actor,
			"moderation", evidence, "warn", "", "", "success"),
		journalEnvelope(prefix+"_result", "result", warn.ChatId, warn.UserId, when, actor,
			"moderation", evidence, "warn", "", "", "success"),
	}
	return p.sendAll(ctx, token, envelopes)
}

func (p *Producer) deliverReport(ctx context.Context, token string, report models.Report, seen bool) error {
	prefix := fmt.Sprintf("e_alita_rep_%d", report.ID)
	envelopes := make([]map[string]any, 0, 4)
	if !seen {
		envelopes = append(envelopes, journalEnvelope(prefix+"_discovered", "discovered", report.ChatId,
			report.ReportedUserId, report.CreatedAt, "user", "report", "жалоба участника", "none", "review", "", ""))
	}
	status := report.Status
	if status == models.ReportStatusDeleted || status == models.ReportStatusDismissed {
		action := "delete"
		decision := "admin_delete"
		result := "success"
		if status == models.ReportStatusDismissed {
			action = "none"
			decision = "admin_dismiss"
			result = "no_action"
		}
		envelopes = append(envelopes,
			journalEnvelope(prefix+"_"+status+"_decided", "decided", report.ChatId, report.ReportedUserId,
				report.CreatedAt, "admin", "report", "решение по жалобе", action, "", decision, ""),
			journalEnvelope(prefix+"_"+status+"_result", "result", report.ChatId, report.ReportedUserId,
				report.CreatedAt, "admin", "report", "решение по жалобе", action, "", "", result),
		)
	}
	if len(envelopes) == 0 {
		return nil
	}
	return p.sendAll(ctx, token, envelopes)
}

func (p *Producer) sendAll(ctx context.Context, token string, envelopes []map[string]any) error {
	for _, envelope := range envelopes {
		if err := p.send(ctx, token, envelope); err != nil {
			return err
		}
	}
	return nil
}

func (p *Producer) send(ctx context.Context, token string, envelope map[string]any) error {
	body, err := json.Marshal(envelope)
	if err != nil {
		return err
	}
	if len(body) > 4096 {
		return errors.New("connector envelope exceeds bound")
	}
	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		request, err := http.NewRequestWithContext(ctx, http.MethodPost, p.endpoint, bytes.NewReader(body))
		if err != nil {
			return err
		}
		request.Header.Set("Authorization", "Bearer "+token)
		request.Header.Set("Content-Type", "application/json")
		response, err := p.client.Do(request)
		if err != nil {
			lastErr = err
			if !sleepContext(ctx, time.Duration(100*(attempt+1))*time.Millisecond) {
				return ctx.Err()
			}
			continue
		}
		raw, _ := io.ReadAll(io.LimitReader(response.Body, 1025))
		_ = response.Body.Close()
		if response.StatusCode == http.StatusAccepted || response.StatusCode == http.StatusOK {
			var ack struct {
				Accepted bool `json:"accepted"`
			}
			if len(raw) <= 1024 && json.Unmarshal(raw, &ack) == nil && ack.Accepted {
				return nil
			}
			lastErr = errors.New("connector ACK invalid")
		} else {
			lastErr = fmt.Errorf("connector status %d", response.StatusCode)
		}
		if !sleepContext(ctx, time.Duration(100*(attempt+1))*time.Millisecond) {
			return ctx.Err()
		}
	}
	if lastErr == nil {
		lastErr = errors.New("connector delivery failed")
	}
	return lastErr
}

func sleepContext(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
