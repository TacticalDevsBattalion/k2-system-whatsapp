package wa

import (
	"context"
	"errors"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
)

type fakeGroups struct {
	list    []*types.GroupInfo
	listErr error
	info    map[types.JID]*types.GroupInfo
	infoErr error
	calls   int
}

func (f *fakeGroups) GetJoinedGroups(context.Context) ([]*types.GroupInfo, error) {
	f.calls++
	return f.list, f.listErr
}

func (f *fakeGroups) GetGroupInfo(_ context.Context, jid types.JID) (*types.GroupInfo, error) {
	if f.infoErr != nil {
		return nil, f.infoErr
	}
	if g, ok := f.info[jid]; ok {
		return g, nil
	}
	return nil, whatsmeow.ErrGroupNotFound
}

func group(id string) *types.GroupInfo {
	return &types.GroupInfo{JID: types.NewJID(id, types.GroupServer)}
}

type clock struct{ t time.Time }

func (c *clock) now() time.Time          { return c.t }
func (c *clock) add(d time.Duration)     { c.t = c.t.Add(d) }
func cacheAt(c *clock) *groupCache       { return &groupCache{now: c.now} }
func jidOf(g *types.GroupInfo) types.JID { return g.JID }

var errRate = errors.New("info query returned status 429: rate-overlimit")

func TestGroupCacheKeepsListWhenRefreshFails(t *testing.T) {
	clk := &clock{t: time.Unix(1_800_000_000, 0)}
	c := cacheAt(clk)
	g := group("1203630001")
	src := &fakeGroups{list: []*types.GroupInfo{g}}
	if _, err := c.get(context.Background(), src, jidOf(g)); err != nil {
		t.Fatalf("first lookup: %v", err)
	}

	clk.add(groupsFresh + time.Second)
	src.listErr = errRate
	if _, err := c.get(context.Background(), src, jidOf(g)); err != nil {
		t.Fatalf("a failed refresh must fall back to the last list, got %v", err)
	}
	if src.calls != 2 {
		t.Fatalf("calls = %d, want 2", src.calls)
	}
	// backing off: sends in the next seconds do not ask WhatsApp again
	clk.add(groupsRetryFirst / 2)
	for range 5 {
		if _, err := c.get(context.Background(), src, jidOf(g)); err != nil {
			t.Fatalf("during backoff: %v", err)
		}
	}
	if src.calls != 2 {
		t.Fatalf("calls during backoff = %d, want 2", src.calls)
	}
	// after the pause it tries again, and a success clears the backoff
	clk.add(groupsRetryFirst)
	src.listErr = nil
	if _, err := c.get(context.Background(), src, jidOf(g)); err != nil {
		t.Fatalf("after backoff: %v", err)
	}
	if src.calls != 3 || c.lastErr != nil || c.retryIn != 0 {
		t.Fatalf("calls=%d lastErr=%v retryIn=%v", src.calls, c.lastErr, c.retryIn)
	}
}

func TestGroupCacheBackoffDoublesAndCaps(t *testing.T) {
	clk := &clock{t: time.Unix(1_800_000_000, 0)}
	c := cacheAt(clk)
	src := &fakeGroups{listErr: errRate}
	var got []time.Duration
	for range 8 {
		_, _ = c.all(context.Background(), src)
		got = append(got, c.retryIn)
		clk.add(c.retryIn)
	}
	want := []time.Duration{15 * time.Second, 30 * time.Second, time.Minute, 2 * time.Minute, 4 * time.Minute, 5 * time.Minute, 5 * time.Minute, 5 * time.Minute}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("backoff = %v, want %v", got, want)
		}
	}
}

func TestGroupCacheNoListIsUnavailableNotNotFound(t *testing.T) {
	c := cacheAt(&clock{t: time.Unix(1_800_000_000, 0)})
	src := &fakeGroups{listErr: errRate}
	_, err := c.get(context.Background(), src, jidOf(group("1203630001")))
	if !errors.Is(err, ErrGroupsUnavailable) || errors.Is(err, ErrChatNotFound) {
		t.Fatalf("err = %v, want ErrGroupsUnavailable", err)
	}
	// during the backoff the same answer, without asking WhatsApp
	_, err = c.get(context.Background(), src, jidOf(group("1203630001")))
	if !errors.Is(err, ErrGroupsUnavailable) || src.calls != 1 {
		t.Fatalf("err = %v calls = %d", err, src.calls)
	}
}

func TestGroupCacheLookupOfGroupOutsideList(t *testing.T) {
	joined := group("1203630002")
	cases := []struct {
		name    string
		info    map[types.JID]*types.GroupInfo
		infoErr error
		want    error
	}{
		{"joined since the refresh", map[types.JID]*types.GroupInfo{joined.JID: joined}, nil, nil},
		{"no such group", nil, whatsmeow.ErrGroupNotFound, ErrChatNotFound},
		{"not a participant", nil, whatsmeow.ErrNotInGroup, ErrChatNotFound},
		{"rate limited", nil, errRate, ErrGroupsUnavailable},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := cacheAt(&clock{t: time.Unix(1_800_000_000, 0)})
			src := &fakeGroups{list: []*types.GroupInfo{group("1203630001")}, info: tc.info, infoErr: tc.infoErr}
			_, err := c.get(context.Background(), src, joined.JID)
			if tc.want == nil {
				if err != nil {
					t.Fatalf("err = %v", err)
				}
				if _, ok := c.byJID[joined.JID]; !ok {
					t.Fatal("a group found by info must join the cached list")
				}
				return
			}
			if !errors.Is(err, tc.want) {
				t.Fatalf("err = %v, want %v", err, tc.want)
			}
		})
	}
}

func TestGroupCacheCallerCancelDoesNotBackOff(t *testing.T) {
	c := cacheAt(&clock{t: time.Unix(1_800_000_000, 0)})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	src := &fakeGroups{listErr: context.Canceled}
	if _, err := c.all(ctx, src); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v", err)
	}
	if c.lastErr != nil || c.retryIn != 0 {
		t.Fatal("a caller's cancel must not start a backoff")
	}
}
