package api

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/TacticalDevsBattalion/k2-system-whatsapp/internal/config"
	"github.com/TacticalDevsBattalion/k2-system-whatsapp/internal/wa"
)

type fakeHealth struct{ owner bool }

func (f fakeHealth) Owner() bool           { return f.owner }
func (f fakeHealth) RabbitEnabled() bool   { return false }
func (f fakeHealth) RabbitConnected() bool { return false }

// auditServer — справжній Handler() (PATH_BASE, CORS, журнал, мультиплексор) над менеджером, що ще не стартував:
// надсилання відповідає 503 WA_NOT_LOGGED_IN без жодної мережі.
func auditServer(t *testing.T, owner bool) (http.Handler, *bytes.Buffer) {
	t.Helper()
	cfg := config.Config{PathBase: "/whatsapp", Environment: "prod", APIDocsOrigin: docsOrigin}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	s := New(cfg, wa.NewManager(cfg, nil, nil, log), nil, fakeHealth{owner: owner}, log, "test")
	buf := &bytes.Buffer{}
	s.auditOut = buf
	return s.Handler(), buf
}

func auditEvents(t *testing.T, buf *bytes.Buffer) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		if line == "" {
			continue
		}
		var e map[string]any
		if err := json.Unmarshal([]byte(line), &e); err != nil {
			t.Fatalf("not JSON: %q: %v", line, err)
		}
		out = append(out, e)
	}
	return out
}

func get(m map[string]any, path ...string) any {
	var cur any = m
	for _, p := range path {
		mm, ok := cur.(map[string]any)
		if !ok {
			return nil
		}
		cur = mm[p]
	}
	return cur
}

func TestAuditSendRecordsCallerBodyAndRefusal(t *testing.T) {
	h, buf := auditServer(t, true)
	body := `{"chatId":"120363432008938282@g.us","message":"Привіт, світ","password":"hunter2","quotedMessageId":"q1"}`
	r := httptest.NewRequest(http.MethodPost, "/whatsapp/messages/chat/send", strings.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set(CallerHeader, "k2-auth")
	r.Header.Set("X-Forwarded-For", "10.0.0.9, 10.20.30.40")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("status %d: %s", w.Code, w.Body)
	}
	ev := auditEvents(t, buf)
	if len(ev) != 1 {
		t.Fatalf("want 1 event, got %d: %s", len(ev), buf)
	}
	e := ev[0]
	checks := map[string][2]any{
		"dataset": {get(e, "event", "dataset"), "k2.audit"},
		"action":  {get(e, "event", "action"), "wa-reader.message.send"},
		"user":    {get(e, "user", "name"), "service:k2-auth"},
		"env":     {get(e, "service", "environment"), "prod"},
		"route":   {get(e, "k2", "audit", "route"), "/messages/chat/send"},
		"ip":      {get(e, "source", "ip"), "10.20.30.40"},
		"outcome": {get(e, "event", "outcome"), "failure"},
		"reason":  {get(e, "event", "reason"), "WhatsApp не прив'язано (потрібен вхід за QR)"},
	}
	for name, c := range checks {
		if c[0] != c[1] {
			t.Errorf("%s: got %v, want %v", name, c[0], c[1])
		}
	}
	content, _ := get(e, "http", "request", "body", "content").(string)
	if !strings.Contains(content, `"password":"***"`) || strings.Contains(content, "hunter2") {
		t.Errorf("request body not masked: %s", content)
	}
	if !strings.Contains(content, "Привіт, світ") {
		t.Errorf("request body lacks the message: %s", content)
	}
	details, _ := get(e, "k2", "audit", "details").(string)
	for _, want := range []string{`"to":"120363432008938282@g.us"`, `"to_kind":"chat"`, `"type":"text"`, `"message_length":12`, `"quoted_message_id":"q1"`} {
		if !strings.Contains(details, want) {
			t.Errorf("details lack %s: %s", want, details)
		}
	}
	if code, _ := get(e, "http", "response", "body", "content").(string); !strings.Contains(code, "WA_NOT_LOGGED_IN") {
		t.Errorf("response body (>= 400) lacks the error code: %v", get(e, "http", "response"))
	}
}

func TestAuditStandbyRefusalAndAnonymous(t *testing.T) {
	h, buf := auditServer(t, false)
	r := httptest.NewRequest(http.MethodPost, "/session/logout", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("status %d", w.Code)
	}
	ev := auditEvents(t, buf)
	if len(ev) != 1 {
		t.Fatalf("events: %s", buf)
	}
	e := ev[0]
	if get(e, "event", "action") != "wa-reader.session.logout" || get(e, "user") != nil {
		t.Errorf("action/user: %v / %v", get(e, "event", "action"), get(e, "user"))
	}
	if get(e, "event", "reason") != "ця репліка в очікуванні: сесією WhatsApp володіє інша" {
		t.Errorf("reason: %v", get(e, "event", "reason"))
	}
}

func TestAuditSkipsProbesAndDocs(t *testing.T) {
	h, buf := auditServer(t, true)
	for _, p := range []string{"/health", "/health/owner", "/ready", "/whatsapp/docs/", "/whatsapp/openapi.json", "/docs/swagger-ui.css"} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, p, nil))
	}
	w := httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodOptions, "/whatsapp/messages/chat/send", nil)
	r.Header.Set("Origin", docsOrigin)
	r.Header.Set("Access-Control-Request-Method", "POST")
	h.ServeHTTP(w, r)
	if buf.Len() != 0 {
		t.Fatalf("probes, docs and preflight must not be journaled: %s", buf)
	}
}

func TestAuditClientEvents(t *testing.T) {
	h, buf := auditServer(t, true)
	payload := `{"events":[{"action":"export","page":"/docs/","details":{"format":"csv","rows":3}}]}`

	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/whatsapp/k2-security/audit", strings.NewReader(payload)))
	if w.Code != http.StatusUnauthorized || buf.Len() != 0 {
		t.Fatalf("without a caller: %d, %s", w.Code, buf)
	}

	r := httptest.NewRequest(http.MethodPost, "/whatsapp/k2-security/audit", strings.NewReader(payload))
	r.Header.Set(CallerHeader, "warspace")
	w = httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusNoContent {
		t.Fatalf("status %d", w.Code)
	}
	ev := auditEvents(t, buf)
	if len(ev) != 1 || get(ev[0], "event", "action") != "wa-reader.ui.export" || get(ev[0], "user", "name") != "service:warspace" {
		t.Fatalf("events: %s", buf)
	}

	buf.Reset()
	r = httptest.NewRequest(http.MethodPost, "/k2-security/audit", strings.NewReader("{not json"))
	r.Header.Set(CallerHeader, "warspace")
	w = httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusBadRequest || buf.Len() != 0 {
		t.Fatalf("bad JSON: %d, %s", w.Code, buf)
	}
}

func TestAuditCallerHeaderValidated(t *testing.T) {
	r := httptest.NewRequest(http.MethodGet, "/chats", nil)
	r.Header.Set(CallerHeader, "bad caller\nwith newline")
	if p := auditPerson(r); p != nil {
		t.Fatalf("unexpected person %v", p)
	}
}
