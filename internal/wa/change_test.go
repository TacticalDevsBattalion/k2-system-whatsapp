package wa

import (
	"testing"
	"time"

	"go.mau.fi/whatsmeow/proto/waE2E"
	"google.golang.org/protobuf/proto"
)

func TestEditedContent(t *testing.T) {
	quote := &waE2E.ContextInfo{StanzaID: proto.String("Q1")}
	video := &waE2E.VideoMessage{Caption: proto.String("старий"), Mimetype: proto.String("video/mp4"), DirectPath: proto.String("/v/1"), FileLength: proto.Uint64(42)}

	got, ok := editedContent(&waE2E.Message{Conversation: proto.String("старий")}, "новий")
	if !ok || got.GetConversation() != "новий" {
		t.Fatalf("text: %v %v", got, ok)
	}

	got, ok = editedContent(&waE2E.Message{ExtendedTextMessage: &waE2E.ExtendedTextMessage{Text: proto.String("старий"), ContextInfo: quote}}, "новий")
	if !ok || got.GetExtendedTextMessage().GetText() != "новий" || got.GetExtendedTextMessage().GetContextInfo().GetStanzaID() != "Q1" {
		t.Fatalf("a reply keeps its quote: %v %v", got, ok)
	}

	orig := &waE2E.Message{VideoMessage: video}
	got, ok = editedContent(orig, "новий")
	v := got.GetVideoMessage()
	if !ok || v.GetCaption() != "новий" || v.GetDirectPath() != "/v/1" || v.GetFileLength() != 42 || v.GetMimetype() != "video/mp4" {
		t.Fatalf("video: the caption changes, the file stays: %v %v", got, ok)
	}
	if video.GetCaption() != "старий" {
		t.Fatal("the stored message was changed in place")
	}

	for _, kind := range []*waE2E.Message{
		{ImageMessage: &waE2E.ImageMessage{}},
		{DocumentMessage: &waE2E.DocumentMessage{}},
	} {
		if _, ok := editedContent(kind, "підпис"); !ok {
			t.Errorf("caption of %v not editable", kind)
		}
	}
	for _, kind := range []*waE2E.Message{
		{AudioMessage: &waE2E.AudioMessage{}},
		{StickerMessage: &waE2E.StickerMessage{}},
		{},
	} {
		if _, ok := editedContent(kind, "текст"); ok {
			t.Errorf("%v has no text to edit", kind)
		}
	}
}

func TestWithinWindow(t *testing.T) {
	sent := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	if !withinWindow(sent, sent.Add(EditWindow), EditWindow) {
		t.Error("15 min after the send is still in the window")
	}
	if withinWindow(sent, sent.Add(EditWindow+time.Second), EditWindow) {
		t.Error("past 15 min is out")
	}
	if !withinWindow(sent, sent.Add(-time.Minute), EditWindow) {
		t.Error("a clock behind WhatsApp's is in the window")
	}
}
