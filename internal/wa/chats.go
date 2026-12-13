package wa

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"

	"github.com/TacticalDevsBattalion/k2-system-whatsapp/internal/ids"
)

// ChatSummary is the 1.x ChatSummaryDto.
type ChatSummary struct {
	ID               string   `json:"id"`
	Name             string   `json:"name,omitempty"`
	DisplayName      string   `json:"displayName"`
	NameSource       string   `json:"nameSource,omitempty"`
	Kind             ids.Kind `json:"kind"`
	IsGroup          bool     `json:"isGroup,omitempty"`
	Subject          string   `json:"subject,omitempty"`
	Description      string   `json:"description,omitempty"`
	ParticipantCount int      `json:"participantCount,omitempty"`
	PhoneNumber      string   `json:"phoneNumber,omitempty"`
	PushName         string   `json:"pushName,omitempty"`
	VerifiedName     string   `json:"verifiedName,omitempty"`
	IsMyContact      bool     `json:"isMyContact,omitempty"`
	IsReadOnly       bool     `json:"isReadOnly,omitempty"`
	Archived         bool     `json:"archived,omitempty"`
	Timestamp        int64    `json:"timestamp,omitempty"`
	UnreadCount      int      `json:"unreadCount,omitempty"`
	Forwarded        bool     `json:"forwarded"`
}

// ChatList is the 1.x ChatListResponse.
type ChatList struct {
	Chats             []ChatSummary `json:"chats"`
	UnreadableChatIDs []string      `json:"unreadableChatIds"`
	Allowlist         []string      `json:"allowlist"`
	UnnamedCount      int           `json:"unnamedCount"`
}

// ListChats lists every chat the account is known to have: the groups it is in (from WhatsApp,
// always current), and the one-to-one chats from history sync and live traffic.
func (m *Manager) ListChats(ctx context.Context) (ChatList, error) {
	cli, err := m.requireReady()
	if err != nil {
		return ChatList{}, err
	}
	byID := map[string]*ChatSummary{}

	groups, err := m.groups.all(ctx, cli)
	if err != nil {
		return ChatList{}, err
	}
	own := cli.Store.ID.ToNonAD()
	for _, g := range groups {
		id := ids.FromJID(g.JID)
		s := &ChatSummary{ID: id, Kind: ids.KindGroup, IsGroup: true, Subject: g.Name, Description: g.Topic,
			ParticipantCount: len(g.Participants)}
		if g.Name != "" {
			s.Name, s.NameSource = g.Name, "subject"
		}
		if g.IsAnnounce {
			s.IsReadOnly = !isAdmin(g, own, cli)
		}
		if !g.GroupCreated.IsZero() {
			s.Timestamp = g.GroupCreated.Unix()
		}
		byID[id] = s
	}

	contacts, _ := cli.Store.Contacts.GetAllContacts(ctx)
	known, err := m.st.ListChats(ctx)
	if err != nil {
		return ChatList{}, err
	}
	for _, c := range known {
		s, ok := byID[c.ID]
		if !ok {
			s = &ChatSummary{ID: c.ID, Kind: ids.KindOf(c.ID), IsGroup: ids.KindOf(c.ID) == ids.KindGroup}
			byID[c.ID] = s
		}
		if c.LastTime != nil && c.LastTime.Unix() > s.Timestamp {
			s.Timestamp = c.LastTime.Unix()
		}
		if c.Archived != nil {
			s.Archived = *c.Archived
		}
		if c.UnreadCount != nil {
			s.UnreadCount = *c.UnreadCount
		}
		if s.Kind == ids.KindPrivate || s.Kind == ids.KindLID {
			describeContact(s, contacts)
		}
		if s.Name == "" && c.Name != nil && *c.Name != "" {
			s.Name, s.NameSource = *c.Name, "title"
		}
	}

	out := ChatList{Chats: make([]ChatSummary, 0, len(byID)), UnreadableChatIDs: []string{}, Allowlist: m.cfg.Rabbit.ChatIDs}
	if out.Allowlist == nil {
		out.Allowlist = []string{}
	}
	for _, s := range byID {
		if s.Name == "" && s.PhoneNumber != "" {
			s.Name, s.NameSource = s.PhoneNumber, "number"
		}
		s.DisplayName = s.Name
		if s.DisplayName == "" {
			s.DisplayName, s.NameSource = ids.UserPart(s.ID), "fallback"
			out.UnnamedCount++
		}
		s.Forwarded = m.allowed(s.ID)
		out.Chats = append(out.Chats, *s)
	}
	sort.Slice(out.Chats, func(i, j int) bool {
		if out.Chats[i].Timestamp != out.Chats[j].Timestamp {
			return out.Chats[i].Timestamp > out.Chats[j].Timestamp
		}
		return out.Chats[i].ID < out.Chats[j].ID
	})
	return out, nil
}

func describeContact(s *ChatSummary, contacts map[types.JID]types.ContactInfo) {
	jid, err := ids.ToJID(s.ID)
	if err != nil {
		return
	}
	if jid.Server == types.DefaultUserServer {
		s.PhoneNumber = jid.User
	}
	ci, ok := contacts[jid]
	if !ok || !ci.Found {
		return
	}
	s.PushName, s.VerifiedName = ci.PushName, ci.BusinessName
	switch {
	case ci.FullName != "":
		s.Name, s.NameSource, s.IsMyContact = ci.FullName, "contact", true
	case ci.FirstName != "":
		s.Name, s.NameSource, s.IsMyContact = ci.FirstName, "contact", true
	case ci.BusinessName != "":
		s.Name, s.NameSource = ci.BusinessName, "verifiedName"
	case ci.PushName != "":
		s.Name, s.NameSource = ci.PushName, "pushname"
	}
}

func isAdmin(g *types.GroupInfo, own types.JID, cli *whatsmeow.Client) bool {
	lid := cli.Store.GetLID()
	for _, p := range g.Participants {
		if p.JID.ToNonAD() == own || (!lid.IsEmpty() && p.LID.ToNonAD() == lid.ToNonAD()) {
			return p.IsAdmin || p.IsSuperAdmin
		}
	}
	return false
}

// Freshness of the joined-groups list and the pause after a failed refresh. Every send to a group
// is checked against the list; asking WhatsApp for all ~600 groups each minute, and again on every
// send after a failure, got the account rate-limited and every send answered 404 (2026-12-12).
const (
	groupsFresh      = 10 * time.Minute
	groupsRetryFirst = 15 * time.Second
	groupsRetryMax   = 5 * time.Minute
)

// groupSource is the part of the WhatsApp client the cache asks (*whatsmeow.Client; a fake in tests).
type groupSource interface {
	GetJoinedGroups(ctx context.Context) ([]*types.GroupInfo, error)
	GetGroupInfo(ctx context.Context, jid types.JID) (*types.GroupInfo, error)
}

// groupCache keeps the joined groups: the send path checks a group id against it, and every lookup
// is a round trip to WhatsApp otherwise. A failed refresh keeps the last list and waits before the
// next try (15 s, doubling up to 5 min); only with no list at all does it answer ErrGroupsUnavailable.
type groupCache struct {
	mu      sync.Mutex
	at      time.Time
	byJID   map[types.JID]*types.GroupInfo
	ordered []*types.GroupInfo

	failedAt time.Time
	retryIn  time.Duration
	lastErr  error

	log *slog.Logger
	now func() time.Time // tests
}

func (c *groupCache) clock() time.Time {
	if c.now != nil {
		return c.now()
	}
	return time.Now()
}

func (c *groupCache) logger() *slog.Logger {
	if c.log != nil {
		return c.log
	}
	return slog.Default()
}

// reset forgets the cached groups (a new client may be a different account).
func (c *groupCache) reset() {
	c.mu.Lock()
	c.byJID, c.ordered, c.at = nil, nil, time.Time{}
	c.failedAt, c.retryIn, c.lastErr = time.Time{}, 0, nil
	c.mu.Unlock()
}

func (c *groupCache) all(ctx context.Context, src groupSource) ([]*types.GroupInfo, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.clock()
	if c.byJID != nil && now.Sub(c.at) < groupsFresh {
		return c.ordered, nil
	}
	if c.lastErr != nil && now.Sub(c.failedAt) < c.retryIn {
		if c.byJID != nil {
			return c.ordered, nil // stale, but the groups an account is in rarely change
		}
		return nil, c.lastErr
	}
	groups, err := src.GetJoinedGroups(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err() // the caller gave up: says nothing about WhatsApp
		}
		c.retryIn = min(max(2*c.retryIn, groupsRetryFirst), groupsRetryMax)
		c.failedAt = now
		c.lastErr = fmt.Errorf("%w: %v", ErrGroupsUnavailable, err)
		c.logger().Warn("Joined groups not refreshed", "err", err, "stale", c.byJID != nil,
			"groups", len(c.ordered), "retryIn", c.retryIn.String())
		if c.byJID != nil {
			return c.ordered, nil
		}
		return nil, c.lastErr
	}
	c.byJID = make(map[types.JID]*types.GroupInfo, len(groups))
	for _, g := range groups {
		c.byJID[g.JID] = g
	}
	c.ordered, c.at = groups, now
	c.failedAt, c.retryIn, c.lastErr = time.Time{}, 0, nil
	return groups, nil
}

// get answers the group, ErrChatNotFound when WhatsApp says the account is not in it (or it does
// not exist), ErrGroupsUnavailable when WhatsApp did not answer.
func (c *groupCache) get(ctx context.Context, src groupSource, jid types.JID) (*types.GroupInfo, error) {
	if _, err := c.all(ctx, src); err != nil {
		return nil, err
	}
	c.mu.Lock()
	g, ok := c.byJID[jid]
	c.mu.Unlock()
	if ok {
		return g, nil
	}
	// Joined since the last refresh: ask for this one group.
	g, err := src.GetGroupInfo(ctx, jid)
	switch {
	case errors.Is(err, whatsmeow.ErrGroupNotFound), errors.Is(err, whatsmeow.ErrNotInGroup):
		return nil, ErrChatNotFound
	case err != nil:
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		c.logger().Warn("Group info not fetched", "chatId", jid.String(), "err", err)
		return nil, fmt.Errorf("%w: %v", ErrGroupsUnavailable, err)
	}
	c.mu.Lock()
	if c.byJID != nil {
		if _, had := c.byJID[g.JID]; !had {
			c.byJID[g.JID] = g
			c.ordered = append(c.ordered, g)
		}
	}
	c.mu.Unlock()
	return g, nil
}
