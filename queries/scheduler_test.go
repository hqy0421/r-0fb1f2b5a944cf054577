package queries

import (
	"net/netip"
	"testing"
	"time"

	"groupferry/listeners"
)

func TestReconcileRequestsCoalesce(t *testing.T) {
	clock := NewManualClock(time.Unix(100, 0))
	scheduler, err := NewScheduler(clock, listeners.NewTable(), DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}
	group := netip.MustParseAddr("239.1.1.1")
	first, created, err := scheduler.RequestReconcile("lab0", group, "gap")
	if err != nil || !created {
		t.Fatalf("first=%v %v", created, err)
	}
	second, created, err := scheduler.RequestReconcile("lab0", group, "duplicate")
	if err != nil || created || second.ID != first.ID {
		t.Fatalf("did not coalesce: %#v %#v", first, second)
	}
}

func TestRefreshFencesLastMemberExpiry(t *testing.T) {
	clock := NewManualClock(time.Unix(100, 0))
	table := listeners.NewTable()
	config := DefaultConfig()
	config.LastMemberInterval = time.Second
	config.LastMemberCount = 2
	scheduler, err := NewScheduler(clock, table, config)
	if err != nil {
		t.Fatal(err)
	}
	key := listeners.Key{Interface: "lab0", Group: netip.MustParseAddr("239.1.1.1"), Receiver: "r"}
	member, _, _ := table.Apply(listeners.Upsert{Key: key, Generation: 1, QueryGeneration: 0, Sequence: 1, ExpiresAt: clock.Now().Add(time.Minute), At: clock.Now()})
	if _, err := scheduler.BeginLastMember(member, "leave"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := scheduler.ObserveResponse(key, 2, 2, time.Minute); err != nil {
		t.Fatal(err)
	}
	clock.Advance(3 * time.Second)
	scheduler.Advance()
	if _, ok := table.Get(key); !ok {
		t.Fatal("refreshed member expired by old probe")
	}
}

func TestLastMemberExpiresWithoutResponse(t *testing.T) {
	clock := NewManualClock(time.Unix(100, 0))
	table := listeners.NewTable()
	config := DefaultConfig()
	config.LastMemberInterval = time.Second
	config.LastMemberCount = 2
	scheduler, err := NewScheduler(clock, table, config)
	if err != nil {
		t.Fatal(err)
	}
	key := listeners.Key{Interface: "lab0", Group: netip.MustParseAddr("239.1.1.1"), Receiver: "r"}
	member, _, _ := table.Apply(listeners.Upsert{Key: key, Generation: 1, Sequence: 1, ExpiresAt: clock.Now().Add(time.Minute), At: clock.Now()})
	if _, err = scheduler.BeginLastMember(member, "leave"); err != nil {
		t.Fatal(err)
	}
	scheduler.Advance()
	clock.Advance(time.Second)
	scheduler.Advance()
	if _, ok := table.Get(key); !ok {
		t.Fatal("expired before response window closed")
	}
	clock.Advance(time.Second)
	events := scheduler.Advance()
	if _, ok := table.Get(key); ok {
		t.Fatal("member remained after last-member timeout")
	}
	if events[len(events)-1].Action != "expire" {
		t.Fatalf("events=%#v", events)
	}
}
