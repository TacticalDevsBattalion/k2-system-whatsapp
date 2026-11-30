package api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func post(h http.Handler, path, body string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set(CallerHeader, "kk-report")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func TestChangeValidation(t *testing.T) {
	cases := []struct {
		path, body, field, reason string
	}{
		{"/messages/chat/edit", `{"messageId":"true_1-2@g.us_ABC","message":"x"}`, "body.chatId", "не вказано чат (chatId)"},
		{"/messages/chat/edit", `{"chatId":"1-2@g.us","message":"x"}`, "body.messageId", "не вказано повідомлення (messageId)"},
		{"/messages/chat/edit", `{"chatId":"1-2@g.us","messageId":"true_1-2@g.us_ABC","message":"  "}`, "body.message", "немає нового тексту (message)"},
		{"/messages/chat/revoke", `{"chatId":"1-2@g.us"}`, "body.messageId", "не вказано повідомлення (messageId)"},
		// not a key a send answered — refused before WhatsApp is asked
		{"/messages/chat/revoke", `{"chatId":"1-2@g.us","messageId":"a_b"}`, "body.messageId", "неправильний id повідомлення"},
	}
	for _, c := range cases {
		h, buf := auditServer(t, true)
		w := post(h, "/whatsapp"+c.path, c.body)
		if w.Code != http.StatusUnprocessableEntity || !strings.Contains(w.Body.String(), c.field) {
			t.Errorf("%s %s: %d %s", c.path, c.body, w.Code, w.Body)
			continue
		}
		e := auditEvents(t, buf)[0]
		if get(e, "event", "reason") != c.reason {
			t.Errorf("%s %s: reason %v", c.path, c.body, get(e, "event", "reason"))
		}
	}
}

// Without idempotencyKey: the server here has no store (the key's path is the sends' one).
func TestChangeAuditAndNotLoggedIn(t *testing.T) {
	for path, action := range map[string]string{"/messages/chat/edit": "wa-reader.message.edit", "/messages/chat/revoke": "wa-reader.message.revoke"} {
		h, buf := auditServer(t, true)
		w := post(h, "/whatsapp"+path, `{"chatId":"120363432008938282@g.us","messageId":"true_120363432008938282@g.us_3EB0ABC_380500000000@c.us","message":"Виправлення"}`)
		if w.Code != http.StatusServiceUnavailable || !strings.Contains(w.Body.String(), "WA_NOT_LOGGED_IN") {
			t.Fatalf("%s: %d %s", path, w.Code, w.Body)
		}
		e := auditEvents(t, buf)[0]
		if get(e, "event", "action") != action || get(e, "user", "name") != "service:kk-report" {
			t.Errorf("%s: action %v, user %v", path, get(e, "event", "action"), get(e, "user", "name"))
		}
		details, _ := get(e, "k2", "audit", "details").(string)
		for _, want := range []string{`"to":"120363432008938282@g.us"`, `"message_id":"true_120363432008938282@g.us_3EB0ABC_380500000000@c.us"`} {
			if !strings.Contains(details, want) {
				t.Errorf("%s: details lack %s: %s", path, want, details)
			}
		}
		if hasLen := strings.Contains(details, `"message_length":11`); hasLen != (path == "/messages/chat/edit") {
			t.Errorf("%s: message_length only for an edit: %s", path, details)
		}
	}
}
