package queries

import (
	"net/netip"
	"testing"
	"time"

	"groupferry/listeners"
)

func sourceLeaseKey() listeners.Key {
	return listeners.Key{Interface: "lab0", Group: netip.MustParseAddr("239.1.1.1"), Receiver: "r"}
}

func TestSourceExpiryFiresAndPrunesOnlyThatSource(t *testing.T) {
	clock := NewManualClock(time.Unix(100, 0))
	table := listeners.NewTable()
	config := DefaultConfig()
	scheduler, err := NewScheduler(clock, table, config)
	if err != nil {
		t.Fatal(err)
	}
	key := sourceLeaseKey()
	a := netip.MustParseAddr("192.0.2.1")
	b := netip.MustParseAddr("192.0.2.2")
	member, _, _ := table.Apply(listeners.Upsert{Key: key, Generation: 1, QueryGeneration: 1, Sequence: 1, ExpiresAt: clock.Now().Add(time.Hour), SourceLeases: map[netip.Addr]time.Time{a: clock.Now().Add(10 * time.Second), b: clock.Now().Add(20 * time.Second)}, At: clock.Now()})
	if _, err := scheduler.ScheduleSourceExpiry(member, a, clock.Now().Add(10*time.Second)); err != nil {
		t.Fatal(err)
	}
	clock.Advance(10 * time.Second)
	events := scheduler.Advance()
	var found bool
	for _, event := range events {
		if event.Action == "source-expire" && event.Source == a {
			found = true
		}
	}
	if !found {
		t.Fatalf("no source-expire event: %#v", events)
	}
	live, _ := table.Get(key)
	if live.SourceActive(a, clock.Now()) {
		t.Fatal("source A still active after its timer fired")
	}
	if !live.SourceActive(b, clock.Now()) {
		t.Fatal("source B was disturbed by A expiry")
	}
	if _, ok := table.Get(key); !ok {
		t.Fatal("whole member removed by a single source expiry")
	}
}

func TestSourceRefreshFencesPendingExpiry(t *testing.T) {
	clock := NewManualClock(time.Unix(100, 0))
	table := listeners.NewTable()
	scheduler, _ := NewScheduler(clock, table, DefaultConfig())
	key := sourceLeaseKey()
	a := netip.MustParseAddr("192.0.2.1")
	member, _, _ := table.Apply(listeners.Upsert{Key: key, Generation: 1, QueryGeneration: 1, Sequence: 1, ExpiresAt: clock.Now().Add(time.Hour), SourceLeases: map[netip.Addr]time.Time{a: clock.Now().Add(10 * time.Second)}, At: clock.Now()})
	first, err := scheduler.ScheduleSourceExpiry(member, a, clock.Now().Add(10*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	// Renew before the first timer is due. The old timer still fires, but its
	// lower query generation is fenced when the lease is already renewed.
	renewed, _, _ := table.RefreshSourceLease(key, a, 1, 2, 2, clock.Now().Add(time.Minute), clock.Now())
	second, err := scheduler.ScheduleSourceExpiry(renewed, a, clock.Now().Add(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if second.ID == first.ID {
		t.Fatal("renewal reused the old timer id")
	}
	clock.Advance(10 * time.Second)
	var sawExpire bool
	for _, event := range scheduler.Advance() {
		if event.Action == "source-expire" && event.Source == a {
			sawExpire = true
		}
	}
	if sawExpire {
		t.Fatal("lower-generation timer expired a renewed source")
	}
	if live, _ := table.Get(key); !live.SourceActive(a, clock.Now()) {
		t.Fatal("source wrongly expired by a superseded timer")
	}
}

func TestSameInstantExpiryAndAllowHigherQueryGenerationWins(t *testing.T) {
	clock := NewManualClock(time.Unix(100, 0))
	table := listeners.NewTable()
	scheduler, _ := NewScheduler(clock, table, DefaultConfig())
	key := sourceLeaseKey()
	a := netip.MustParseAddr("192.0.2.1")
	member, _, _ := table.Apply(listeners.Upsert{Key: key, Generation: 1, QueryGeneration: 1, Sequence: 1, ExpiresAt: clock.Now().Add(time.Hour), SourceLeases: map[netip.Addr]time.Time{a: clock.Now().Add(10 * time.Second)}, At: clock.Now()})
	if _, err := scheduler.ScheduleSourceExpiry(member, a, clock.Now().Add(10*time.Second)); err != nil {
		t.Fatal(err)
	}
	// At the exact expiry instant a new ALLOW with a higher query generation lands.
	clock.Advance(10 * time.Second)
	renewed, _, err := table.RefreshSourceLease(key, a, 1, 2, 2, clock.Now().Add(time.Minute), clock.Now())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := scheduler.ScheduleSourceExpiry(renewed, a, clock.Now().Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	// The old timer is still queued for this same instant and must fence itself.
	events := scheduler.Advance()
	var sawExpire, sawFence bool
	for _, event := range events {
		if event.Source != a {
			continue
		}
		switch event.Action {
		case "source-expire":
			sawExpire = true
		case "source-expiry-fenced":
			sawFence = true
		}
	}
	if sawExpire {
		t.Fatal("lower-generation expiry won same-instant arbitration")
	}
	if !sawFence {
		t.Fatalf("expected a fenced old timer, events=%#v", events)
	}
	if live, _ := table.Get(key); !live.SourceActive(a, clock.Now()) {
		t.Fatal("higher query generation did not keep the source alive")
	}
}

func TestMemberRemovalCancelsSourceExpiryTimers(t *testing.T) {
	clock := NewManualClock(time.Unix(100, 0))
	table := listeners.NewTable()
	scheduler, _ := NewScheduler(clock, table, DefaultConfig())
	key := sourceLeaseKey()
	a := netip.MustParseAddr("192.0.2.1")
	b := netip.MustParseAddr("192.0.2.2")
	member, _, _ := table.Apply(listeners.Upsert{Key: key, Generation: 1, QueryGeneration: 1, Sequence: 1, ExpiresAt: clock.Now().Add(time.Hour), SourceLeases: map[netip.Addr]time.Time{a: clock.Now().Add(10 * time.Second), b: clock.Now().Add(20 * time.Second)}, At: clock.Now()})
	if _, err := scheduler.ScheduleSourceExpiry(member, a, clock.Now().Add(10*time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := scheduler.ScheduleSourceExpiry(member, b, clock.Now().Add(20*time.Second)); err != nil {
		t.Fatal(err)
	}
	if pending := len(scheduler.Pending()); pending != 2 {
		t.Fatalf("pending=%d want 2", pending)
	}
	if cancelled := scheduler.CancelSourceExpiries(key); cancelled != 2 {
		t.Fatalf("cancelled=%d want 2", cancelled)
	}
	clock.Advance(30 * time.Second)
	for _, event := range scheduler.Advance() {
		if event.Action == "source-expire" {
			t.Fatalf("timer fired after member cleanup: %#v", event)
		}
	}
}
