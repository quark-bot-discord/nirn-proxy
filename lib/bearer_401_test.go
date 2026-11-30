package lib

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// seq answers with the given statuses in order, then 200.
func newSeqQueue(qt QueueType, statuses ...int) (*RequestQueue, *fakeDiscord) {
	f := &fakeDiscord{}
	q := newTestQueue(f)
	q.queueType = qt
	q.processor = func(ctx2 context.Context, item *QueueItem) (*http.Response, error) {
		n := int(atomic.LoadInt64(&f.calls))
		f.status = 200
		if n < len(statuses) {
			f.status = statuses[n]
		}
		return f.process(ctx2, item)
	}
	return q, f
}

func send(q *RequestQueue, path string) int {
	req := httptest.NewRequest("GET", path, nil)
	rec, _ := doQueue(q, req, PriorityHigh, time.Time{})
	return rec.Code
}

func TestBotQueueLocksPermanentlyOn401(t *testing.T) {
	q, f := newSeqQueue(Bot, 401)
	if c := send(q, "/api/v10/users/@me/guilds"); c != 401 {
		t.Fatalf("first = %d", c)
	}
	if c := send(q, "/api/v10/users/@me/guilds"); c != 401 || f.calls != 1 {
		t.Fatalf("second = %d calls=%d, want locked 401 without upstream call", c, f.calls)
	}
}

func TestBearerQueueDoesNotStayLockedAfter401(t *testing.T) {
	t.Setenv("BEARER_401_LOCK_SECONDS", "0")
	q, f := newSeqQueue(Bearer, 401)
	if c := send(q, "/api/v10/users/@me/guilds"); c != 401 {
		t.Fatalf("first = %d", c)
	}
	if c := send(q, "/api/v10/users/@me/guilds"); c != 200 || f.calls != 2 {
		t.Fatalf("second = %d calls=%d, want 200 passed through", c, f.calls)
	}
	if atomic.LoadInt64(q.isTokenInvalid) != 0 {
		t.Fatal("bearer queue must never set the permanent lock")
	}
}

func TestBearerQueueShortLockThenRecovers(t *testing.T) {
	t.Setenv("BEARER_401_LOCK_SECONDS", "1")
	q, f := newSeqQueue(Bearer, 401)
	send(q, "/api/v10/users/@me/guilds")
	if c := send(q, "/api/v10/users/@me/guilds"); c != 401 || f.calls != 1 {
		t.Fatalf("during window = %d calls=%d, want local 401", c, f.calls)
	}
	time.Sleep(1100 * time.Millisecond)
	if c := send(q, "/api/v10/users/@me/guilds"); c != 200 || f.calls != 2 {
		t.Fatalf("after window = %d calls=%d, want 200", c, f.calls)
	}
}

func TestWebhookAndInteractionRoutes401DoNotLock(t *testing.T) {
	for _, qt := range []QueueType{Bot, Bearer} {
		for _, path := range []string{"/api/v10/webhooks/1/tok/messages/@original", "/api/v10/interactions/1/" + strings.Repeat("a", 140) + "/callback"} {
			q, f := newSeqQueue(qt, 401)
			send(q, path)
			if c := send(q, path); c != 200 || f.calls != 2 {
				t.Fatalf("type=%v path=%s second=%d calls=%d", qt, path, c, f.calls)
			}
		}
	}
}
