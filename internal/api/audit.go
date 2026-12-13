package api

import (
	"context"
	"errors"
	"net"
	"net/http"
	"regexp"
	"strings"

	k2security "github.com/TacticalDevsBattalion/kk-security-lib/go"

	"github.com/TacticalDevsBattalion/k2-system-whatsapp/internal/wa"
)

// Журнал дій (k2.audit, kk-security-lib spec §10): кожен запит до шлюзу — одна ECS-подія рядком JSON у stdout
// (Filebeat → sec-k2audit-* → Варта). Шлюз без входу: викликачі — сервіси К-2 (K2 Auth, Варта, Протоколіст,
// «Новини», Сліди, charity…) і зрідка людина через Swagger UI. Особа — заголовок X-K2-Caller, який викликач
// ставить сам (НЕ перевіряється: шлюз токенів не приймає), інакше — анонімно, і тоді в події лишається
// source.ip (под викликача або клієнт за ingress).

// AuditApp — назва застосунку в подіях журналу (як service у логах).
const AuditApp = "wa-reader"

// CallerHeader — назва сервісу-викликача, яку він ставить сам («litopys», «k2-auth/notices»…).
const CallerHeader = "X-K2-Caller"

var callerRe = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:/@-]{0,99}$`)

// auditPerson — сервіс-викликач з X-K2-Caller; без заголовка (чи з непридатним) — nil (анонімно).
func auditPerson(r *http.Request) *k2security.AuditPerson {
	v := strings.TrimSpace(r.Header.Get(CallerHeader))
	if !callerRe.MatchString(v) {
		return nil
	}
	login := "service:" + v
	return &k2security.AuditPerson{ID: login, Login: login, Name: login + " (не перевірено)"}
}

// auditSourceIP — за ingress (haproxy дописує X-Forwarded-For) — останній запис, тобто той, кого бачив
// ingress; напряму через Service — адреса пода викликача.
func auditSourceIP(r *http.Request) string {
	if xff := r.Header.Values("X-Forwarded-For"); len(xff) > 0 {
		parts := strings.Split(xff[len(xff)-1], ",")
		if ip := strings.TrimSpace(parts[len(parts)-1]); net.ParseIP(ip) != nil {
			return ip
		}
	}
	if h, _, err := net.SplitHostPort(r.RemoteAddr); err == nil {
		return h
	}
	return r.RemoteAddr
}

// auditSkip — не дії: проби й моніторинг (/health*, /ready), статика Swagger UI і спека.
func auditSkip(r *http.Request) bool {
	p := r.URL.Path
	switch {
	case p == "/ready", p == "/health", strings.HasPrefix(p, "/health/"), p == "/favicon.ico", p == "/metrics":
		return true
	case p == "/openapi.json", p == "/docs", strings.HasPrefix(p, "/docs/"):
		return true
	}
	return false
}

func (s *Server) auditOptions() k2security.AuditOptions {
	return k2security.AuditOptions{
		App:         AuditApp,
		Environment: s.cfg.Environment,
		Who:         auditPerson,
		SourceIP:    auditSourceIP,
		Skip:        auditSkip,
		Out:         s.auditOut,
	}
}

// note — коротко для обробників.
func note(r *http.Request, action string, details map[string]any) {
	k2security.NoteAudit(r, k2security.AuditNote{Action: action, Details: details})
}

// refuse — причина відмови людською мовою (у event.reason), код помилки — у подробиці.
func refuse(r *http.Request, code, reason string) {
	k2security.NoteAudit(r, k2security.AuditNote{Reason: reason, Details: map[string]any{"code": code}})
}

// sendDetails — що й кому надсилається: адресат (номер чи чат), тип, довжина тексту, файли (ім'я, тип, розмір).
// Сам текст і так є в тілі запиту (JSON); для multipart тіла в журналі немає, тому тут лише довжина.
func sendDetails(kind, to, message string, files []attachmentInfo, quoted, idemKey string) map[string]any {
	d := map[string]any{
		"to":             to,
		"to_kind":        kind,
		"type":           "text",
		"message_length": len([]rune(message)),
	}
	if len(files) > 0 {
		d["type"] = "media"
		d["files"] = files
	}
	if quoted != "" {
		d["quoted_message_id"] = quoted
	}
	if idemKey != "" {
		d["idempotency_key"] = idemKey
	}
	return d
}

// changeDetails — правка чи видалення: чат, повідомлення, довжина нового тексту, ключ ідемпотентності.
func changeDetails(b changeBody, edit bool) map[string]any {
	d := map[string]any{"to": strings.TrimSpace(b.ChatID), "to_kind": "chat", "message_id": strings.TrimSpace(b.MessageID)}
	if edit {
		d["message_length"] = len([]rune(b.Message))
	}
	if k := strings.TrimSpace(b.IdempotencyKey); k != "" {
		d["idempotency_key"] = k
	}
	return d
}

type attachmentInfo struct {
	Filename string `json:"filename,omitempty"`
	Mimetype string `json:"mimetype,omitempty"`
	Bytes    int    `json:"bytes"`
}

func deref(p *string) string {
	if p == nil {
		return ""
	}
	return strings.TrimSpace(*p)
}

// filesInfo — файли JSON-тіла: розмір — оцінка з довжини base64 (до розбору).
func filesInfo(in []fileDTO) []attachmentInfo {
	out := make([]attachmentInfo, 0, len(in))
	for _, f := range in {
		raw := f.Base64
		if j := strings.Index(raw, ";base64,"); j >= 0 && strings.HasPrefix(raw, "data:") {
			raw = raw[j+len(";base64,"):]
		}
		out = append(out, attachmentInfo{Filename: f.Filename, Mimetype: f.Mimetype,
			Bytes: len(strings.TrimRight(strings.TrimSpace(raw), "=")) * 3 / 4})
	}
	return out
}

func attachmentsInfo(in []wa.Attachment) []attachmentInfo {
	out := make([]attachmentInfo, 0, len(in))
	for _, a := range in {
		out = append(out, attachmentInfo{Filename: a.Filename, Mimetype: a.Mimetype, Bytes: len(a.Data)})
	}
	return out
}

// noteSent — результат надсилання: куди пішло (канонічний чат) і id повідомлення.
func noteSent(r *http.Request, res wa.SendResult) {
	note(r, "", map[string]any{"chat_id": res.ChatID, "message_id": res.MessageID, "sent_messages": res.SentMessages})
}

// failReason — чому надсилання чи дію з сесією не виконано, людською мовою.
func failReason(err error) string {
	var se *wa.SendError
	switch {
	case errors.Is(err, wa.ErrNotLoggedIn), errors.Is(err, wa.ErrNotStarted):
		return "WhatsApp не прив'язано (потрібен вхід за QR)"
	case errors.Is(err, wa.ErrNotReady):
		return "WhatsApp не підключено — чекаємо перепідключення"
	case errors.Is(err, wa.ErrInvalidChatID):
		return "неправильний id чату"
	case errors.Is(err, wa.ErrNumberNotFound):
		return "номер не зареєстровано у WhatsApp"
	case errors.Is(err, wa.ErrGroupsUnavailable):
		return "WhatsApp не відповів на перевірку групи — повторити пізніше"
	case errors.Is(err, wa.ErrChatNotFound):
		return "чат недоступний прив'язаному акаунту"
	case errors.Is(err, wa.ErrBadAttachment):
		return "непридатне вкладення: " + err.Error()
	case errors.Is(err, wa.ErrEmptyMessage):
		return "немає ні тексту, ні файлів"
	case errors.Is(err, wa.ErrInvalidMessageID):
		return "неправильний id повідомлення"
	case errors.Is(err, wa.ErrMessageNotFound):
		return "такого повідомлення шлюзу в чаті немає (не надсилалось, видалене чи старше за історію)"
	case errors.Is(err, wa.ErrNotOwnMessage):
		return "повідомлення надіслав не шлюз — змінювати не можна"
	case errors.Is(err, wa.ErrNotEditable):
		return "у повідомлення немає тексту чи підпису"
	case errors.Is(err, wa.ErrEditWindowPassed):
		return "минуло 15 хв — WhatsApp правку не покаже"
	case errors.Is(err, wa.ErrRevokeWindowPassed):
		return "минуло два дні — WhatsApp не видалить для всіх"
	case errors.As(err, &se):
		return "WhatsApp не прийняв повідомлення: " + err.Error()
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return "запит скасовано до відповіді WhatsApp"
	}
	return ""
}
