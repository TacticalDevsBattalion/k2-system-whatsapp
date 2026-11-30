package wa

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"google.golang.org/protobuf/proto"

	"github.com/TacticalDevsBattalion/k2-system-whatsapp/internal/ids"
	"github.com/TacticalDevsBattalion/k2-system-whatsapp/internal/store"
)

// Editing and deleting what this gateway sent (POST /messages/chat/edit, /messages/chat/revoke).

// EditWindow: WhatsApp shows an edit made within 15 minutes of the send. whatsmeow's 20 minutes is
// the server's tolerance — a later edit is accepted and shown to nobody, so the gateway refuses it.
const EditWindow = 15 * time.Minute

// RevokeWindow: «delete for everyone» works for about two days after the send.
const RevokeWindow = 48 * time.Hour

var (
	ErrInvalidMessageID   = errors.New("not a message id")
	ErrMessageNotFound    = errors.New("message not known to this gateway")
	ErrNotOwnMessage      = errors.New("message not sent by this gateway")
	ErrNotEditable        = errors.New("message kind has no text to edit")
	ErrEditWindowPassed   = errors.New("edit window passed")
	ErrRevokeWindowPassed = errors.New("revoke window passed")
)

// revokedType is what wa_messages says of a deleted message (inbound deletions too).
const revokedType = "revoked"

// own is a message this gateway sent, found for a change.
type own struct {
	cli  *whatsmeow.Client
	to   types.JID
	rec  store.Message
	key  string // its id as callers know it (what the send answered)
	chat string
}

func (m *Manager) ownMessage(ctx context.Context, chatID, messageID string) (own, error) {
	norm, err := ids.NormalizeChatID(chatID)
	if err != nil {
		return own{}, err
	}
	key, ok := ids.ParseMessageKey(messageID)
	if !ok {
		return own{}, ErrInvalidMessageID
	}
	cli, err := m.requireReady()
	if err != nil {
		return own{}, err
	}
	rec, err := m.st.FindMessage(ctx, norm, key.ID)
	if errors.Is(err, store.ErrNotFound) || (err == nil && rec.Chat != norm) {
		return own{}, ErrMessageNotFound
	}
	if err != nil {
		return own{}, err
	}
	if !rec.FromMe {
		return own{}, ErrNotOwnMessage
	}
	to, _ := ids.ToJID(norm)
	return own{cli: cli, to: to, rec: rec, key: m.ownKey(cli, to, norm, rec.ID), chat: norm}, nil
}

// ownKey is the 1.x id of a message the account sent.
func (m *Manager) ownKey(cli *whatsmeow.Client, to types.JID, chat, id string) string {
	key := ids.MessageKey{FromMe: true, Chat: chat, ID: id}
	if to.Server == types.GroupServer || to.Server == types.BroadcastServer {
		key.Participant = ids.FromJID(cli.Store.ID.ToNonAD())
	}
	return key.String()
}

// EditMessage replaces the text of a message, or the caption of a photo, video or document.
func (m *Manager) EditMessage(ctx context.Context, chatID, messageID, text string) (SendResult, error) {
	if strings.TrimSpace(text) == "" {
		return SendResult{}, ErrEmptyMessage
	}
	o, err := m.ownMessage(ctx, chatID, messageID)
	if err != nil {
		return SendResult{}, err
	}
	if o.rec.Type == revokedType {
		return SendResult{}, ErrMessageNotFound
	}
	if !withinWindow(o.rec.Time, time.Now(), EditWindow) {
		return SendResult{}, ErrEditWindowPassed
	}
	var orig waE2E.Message
	if err := proto.Unmarshal(o.rec.Raw, &orig); err != nil || len(o.rec.Raw) == 0 {
		return SendResult{}, ErrNotEditable
	}
	edited, ok := editedContent(&orig, text)
	if !ok {
		return SendResult{}, ErrNotEditable
	}
	if err := m.sendChange(ctx, o, o.cli.BuildEdit(o.to, o.rec.ID, edited)); err != nil {
		return SendResult{}, err
	}
	raw, _ := proto.Marshal(edited)
	if err := m.st.SaveSentEdit(context.WithoutCancel(ctx), o.chat, o.rec.ID, text, raw); err != nil {
		m.log.Warn("Edit sent but not recorded (a reply will quote the old text)", "chatId", o.chat, "id", o.rec.ID, "err", err)
	}
	m.log.Info("Message edited", "chatId", o.chat, "messageId", o.key)
	return SendResult{Success: true, ChatID: o.chat, SentMessages: 1, MessageID: o.key}, nil
}

// RevokeMessage deletes a message for everyone. One already deleted answers as done.
func (m *Manager) RevokeMessage(ctx context.Context, chatID, messageID string) (SendResult, error) {
	o, err := m.ownMessage(ctx, chatID, messageID)
	if err != nil {
		return SendResult{}, err
	}
	done := SendResult{Success: true, ChatID: o.chat, SentMessages: 1, MessageID: o.key}
	if o.rec.Type == revokedType {
		return done, nil
	}
	if !withinWindow(o.rec.Time, time.Now(), RevokeWindow) {
		return SendResult{}, ErrRevokeWindowPassed
	}
	if err := m.sendChange(ctx, o, o.cli.BuildRevoke(o.to, types.EmptyJID, o.rec.ID)); err != nil {
		return SendResult{}, err
	}
	if _, err := m.st.SaveEvent(context.WithoutCancel(ctx), o.chat, o.rec.ID, nil, revokedType, nil); err != nil {
		m.log.Warn("Deletion sent but not recorded", "chatId", o.chat, "id", o.rec.ID, "err", err)
	}
	m.log.Info("Message deleted", "chatId", o.chat, "messageId", o.key)
	return done, nil
}

// sendChange sends an edit or a revocation in the same queue as messages.
func (m *Manager) sendChange(ctx context.Context, o own, msg *waE2E.Message) error {
	m.sendMu.Lock()
	defer m.sendMu.Unlock()
	if err := m.throttle(ctx); err != nil {
		return err
	}
	_, err := o.cli.SendMessage(ctx, o.to, msg)
	m.lastSend = time.Now()
	if err != nil {
		if errors.Is(err, whatsmeow.ErrNotLoggedIn) || errors.Is(err, whatsmeow.ErrNotConnected) {
			return ErrNotReady
		}
		return &SendError{fmt.Errorf("change of %s: %w", o.rec.ID, err)}
	}
	return nil
}

// withinWindow: sent no longer than window ago. The send's time is WhatsApp's; a clock a little
// ahead of it only shortens the window.
func withinWindow(sent, now time.Time, window time.Duration) bool {
	return now.Sub(sent) <= window
}

// editedContent is the message as it should read now: the text replaced, or the caption of the
// same media (the file itself stays). ok is false for what has no text (audio, stickers…).
func editedContent(orig *waE2E.Message, text string) (*waE2E.Message, bool) {
	switch {
	case orig.Conversation != nil:
		return &waE2E.Message{Conversation: proto.String(text)}, true
	case orig.ExtendedTextMessage != nil:
		t := proto.Clone(orig.GetExtendedTextMessage()).(*waE2E.ExtendedTextMessage)
		t.Text = proto.String(text)
		return &waE2E.Message{ExtendedTextMessage: t}, true
	case orig.ImageMessage != nil:
		v := proto.Clone(orig.GetImageMessage()).(*waE2E.ImageMessage)
		v.Caption = proto.String(text)
		return &waE2E.Message{ImageMessage: v}, true
	case orig.VideoMessage != nil:
		v := proto.Clone(orig.GetVideoMessage()).(*waE2E.VideoMessage)
		v.Caption = proto.String(text)
		return &waE2E.Message{VideoMessage: v}, true
	case orig.DocumentMessage != nil:
		v := proto.Clone(orig.GetDocumentMessage()).(*waE2E.DocumentMessage)
		v.Caption = proto.String(text)
		return &waE2E.Message{DocumentMessage: v}, true
	}
	return nil, false
}
