package listeners

import (
	"errors"
	"net/netip"
	"path/filepath"
	"testing"
	"time"
)

func srcA() netip.Addr { return netip.MustParseAddr("192.0.2.1") }
func srcB() netip.Addr { return netip.MustParseAddr("192.0.2.2") }

func TestSourceLeaseRefreshDoesNotExtendOtherSource(t *testing.T) {
	table := NewTable()
	now := time.Unix(100, 0).UTC()
	key := testKey("r1")
	a := srcA()
	b := srcB()
	if _, _, err := table.Apply(Upsert{
		Key: key, Generation: 1, QueryGeneration: 1, Sequence: 1,
		ExpiresAt:    now.Add(time.Minute),
		SourceLeases: map[netip.Addr]time.Time{a: now.Add(30 * time.Second), b: now.Add(40 * time.Second)},
		At:           now,
	}); err != nil {
		t.Fatal(err)
	}
	// Refresh only A, far in the future. B's lease must be untouched.
	if _, changed, err := table.RefreshSourceLease(key, a, 1, 1, 2, now.Add(5*time.Minute), now.Add(time.Second)); err != nil {
		t.Fatal(err)
	} else if !changed {
		t.Fatal("source A refresh was not recorded")
	}
	member, _ := table.Get(key)
	if got := member.SourceLeases[a]; !got.Equal(now.Add(5 * time.Minute)) {
		t.Fatalf("A lease not extended: %v", got)
	}
	if got := member.SourceLeases[b]; !got.Equal(now.Add(40 * time.Second)) {
		t.Fatalf("B lease changed when only A refreshed: %v", got)
	}
}

func TestSourceLeaseRefreshFencedByGeneration(t *testing.T) {
	table := NewTable()
	now := time.Unix(100, 0).UTC()
	key := testKey("r1")
	a := srcA()
	_, _, _ = table.Apply(Upsert{Key: key, Generation: 2, QueryGeneration: 4, Sequence: 8, ExpiresAt: now.Add(time.Minute), SourceLeases: map[netip.Addr]time.Time{a: now.Add(30 * time.Second)}, At: now})
	// A delayed report from the old generation cannot renew the source.
	if _, _, err := table.RefreshSourceLease(key, a, 1, 4, 99, now.Add(time.Hour), now); !errors.Is(err, ErrStaleGeneration) {
		t.Fatalf("err=%v", err)
	}
	member, _ := table.Get(key)
	if got := member.SourceLeases[a]; !got.Equal(now.Add(30 * time.Second)) {
		t.Fatal("stale generation extended source lease")
	}
	// A lower query generation is fenced too.
	if _, _, err := table.RefreshSourceLease(key, a, 2, 3, 9, now.Add(time.Hour), now); !errors.Is(err, ErrStaleQuery) {
		t.Fatalf("err=%v", err)
	}
}

func TestExpireSourceOnlyDropsOneSource(t *testing.T) {
	table := NewTable()
	now := time.Unix(100, 0).UTC()
	key := testKey("r1")
	a := srcA()
	b := srcB()
	_, _, _ = table.Apply(Upsert{Key: key, Generation: 1, QueryGeneration: 1, Sequence: 1, ExpiresAt: now.Add(time.Minute), SourceLeases: map[netip.Addr]time.Time{a: now.Add(30 * time.Second), b: now.Add(20 * time.Second)}, At: now})
	member, removed, err := table.ExpireSource(key, b, 1, 1, now.Add(20*time.Second))
	if err != nil || !removed {
		t.Fatalf("removed=%v err=%v", removed, err)
	}
	// The lapsed entry is retained (not deleted) so the source stays inactive
	// instead of silently inheriting the still-live member-wide lease.
	if _, stillB := member.SourceLeases[b]; !stillB {
		t.Fatal("expired source B entry was dropped instead of retained")
	}
	if got := member.SourceLeases[a]; !got.Equal(now.Add(30 * time.Second)) {
		t.Fatalf("source A disturbed by B expiry: %v", got)
	}
	// The member itself is still present and active for A.
	live, ok := table.Get(key)
	if !ok || !live.Active(now.Add(20*time.Second)) {
		t.Fatal("member removed when only one source expired")
	}
	if !live.SourceActive(a, now.Add(20*time.Second)) {
		t.Fatal("source A no longer active after B expired")
	}
	if live.SourceActive(b, now.Add(20*time.Second)) {
		t.Fatal("expired source B still reported active")
	}
}

func TestExpireSourceHigherQueryGenerationWins(t *testing.T) {
	table := NewTable()
	now := time.Unix(100, 0).UTC()
	key := testKey("r1")
	a := srcA()
	_, _, _ = table.Apply(Upsert{Key: key, Generation: 1, QueryGeneration: 1, Sequence: 1, ExpiresAt: now.Add(time.Minute), SourceLeases: map[netip.Addr]time.Time{a: now.Add(10 * time.Second)}, At: now})
	// A same-instant ALLOW carries a higher query generation and renews the lease.
	if _, changed, err := table.RefreshSourceLease(key, a, 1, 2, 2, now.Add(time.Minute), now.Add(10*time.Second)); err != nil || !changed {
		t.Fatalf("refresh changed=%v err=%v", changed, err)
	}
	// The old timer (fence generation 1) fires at the same instant and must be fenced.
	if _, removed, err := table.ExpireSource(key, a, 1, 1, now.Add(10*time.Second)); err != nil || removed {
		t.Fatalf("stale timer removed renewed source: removed=%v err=%v", removed, err)
	}
	member, _ := table.Get(key)
	if !member.SourceActive(a, now.Add(10*time.Second)) {
		t.Fatal("higher query generation did not win same-instant arbitration")
	}
}

func TestDuplicateSourceRefreshIsIdempotent(t *testing.T) {
	table := NewTable()
	now := time.Unix(100, 0).UTC()
	key := testKey("r1")
	a := srcA()
	_, _, _ = table.Apply(Upsert{Key: key, Generation: 1, QueryGeneration: 1, Sequence: 1, ExpiresAt: now.Add(time.Hour), At: now})
	expiry := now.Add(time.Minute)
	first, changed, err := table.RefreshSourceLease(key, a, 1, 1, 7, expiry, now)
	if err != nil || !changed {
		t.Fatalf("first refresh changed=%v err=%v", changed, err)
	}
	revision := table.View(0).Revision
	// Same generation/sequence/query-generation triple is a retransmission.
	again, changedAgain, err := table.RefreshSourceLease(key, a, 1, 1, 7, expiry, now)
	if err != nil || changedAgain {
		t.Fatalf("duplicate refresh changed=%v err=%v", changedAgain, err)
	}
	if table.View(0).Revision != revision {
		t.Fatal("duplicate source refresh created a new change revision")
	}
	if !again.SourceLeases[a].Equal(first.SourceLeases[a]) {
		t.Fatal("idempotent refresh altered the lease")
	}
}

func TestSourceActiveFallsBackToMemberLease(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	key := testKey("r1")
	a := srcA()
	legacy := Member{Key: key, Generation: 1, ExpiresAt: now.Add(time.Minute)}
	if !legacy.SourceActive(a, now.Add(30*time.Second)) {
		t.Fatal("legacy member without source lease should inherit member lease")
	}
	if legacy.SourceActive(a, now.Add(time.Minute)) {
		t.Fatal("expired member lease should not keep source active")
	}
}

func TestSnapshotPreservesSourceLeases(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "members.json")
	table := NewTable()
	now := time.Unix(100, 0).UTC()
	key := testKey("r1")
	a := srcA()
	b := srcB()
	_, _, _ = table.Apply(Upsert{Key: key, Generation: 1, QueryGeneration: 1, Sequence: 1, ExpiresAt: now.Add(time.Minute), SourceLeases: map[netip.Addr]time.Time{a: now.Add(30 * time.Second), b: now.Add(45 * time.Second)}, At: now})
	store := SnapshotStore{Path: path}
	if err := store.Save(table, now); err != nil {
		t.Fatal(err)
	}
	restoredAt := now.Add(5 * time.Second)
	members, _, _, err := store.Load(restoredAt, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if len(members) != 1 {
		t.Fatalf("members=%d", len(members))
	}
	leases := members[0].SourceLeases
	if len(leases) != 2 {
		t.Fatalf("source leases not restored: %#v", leases)
	}
	// Remaining lease is rebased onto the restore clock using the remaining
	// duration captured at save time, the same convention as member leases
	// (downtime is not subtracted).
	if got := leases[a]; !got.Equal(restoredAt.Add(30 * time.Second)) {
		t.Fatalf("A remaining lease wrong: %v", got)
	}
	if got := leases[b]; !got.Equal(restoredAt.Add(45 * time.Second)) {
		t.Fatalf("B remaining lease wrong: %v", got)
	}
}

func TestExpiredSourceLeaseStaysInactiveAcrossRestart(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "members.json")
	table := NewTable()
	now := time.Unix(100, 0).UTC()
	key := testKey("r1")
	a := srcA()
	_, _, _ = table.Apply(Upsert{Key: key, Generation: 1, QueryGeneration: 1, Sequence: 1, ExpiresAt: now.Add(time.Hour), SourceLeases: map[netip.Addr]time.Time{a: now.Add(10 * time.Second)}, At: now})
	if _, removed, err := table.ExpireSource(key, a, 1, 1, now.Add(10*time.Second)); err != nil || !removed {
		t.Fatalf("expire removed=%v err=%v", removed, err)
	}
	if err := (SnapshotStore{Path: path}).Save(table, now.Add(10*time.Second)); err != nil {
		t.Fatal(err)
	}
	restoredAt := now.Add(time.Minute)
	members, _, _, err := (SnapshotStore{Path: path}).Load(restoredAt, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if len(members) != 1 {
		t.Fatalf("members=%d", len(members))
	}
	restored := members[0]
	if restored.SourceActive(a, restoredAt) {
		t.Fatal("expired source lease was resurrected by restart fallback")
	}
	// A fresh higher-generation ALLOW renews the source and makes it live again.
	if _, changed, err := table.RefreshSourceLease(key, a, 1, 2, 2, restoredAt.Add(time.Minute), restoredAt); err != nil || !changed {
		t.Fatalf("re-allow changed=%v err=%v", changed, err)
	}
	if live, _ := table.Get(key); !live.SourceActive(a, restoredAt) {
		t.Fatal("renewed source did not become active")
	}
}

func TestLegacySnapshotHasNoSourceLeases(t *testing.T) {
	path := filepath.Join("..", "examples", "v1-members.json")
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	members, _, _, err := (SnapshotStore{Path: path}).Load(now, 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	for _, member := range members {
		if member.SourceLeases != nil {
			t.Fatalf("legacy member gained source leases: %#v", member)
		}
	}
}
