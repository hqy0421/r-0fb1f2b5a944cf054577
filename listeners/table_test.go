package listeners

import (
	"errors"
	"net/netip"
	"path/filepath"
	"testing"
	"time"
)

func testKey(receiver string) Key {
	return Key{Interface: "lab0", Group: netip.MustParseAddr("239.1.1.1"), Receiver: receiver}
}

func TestGenerationFencesDelayedRefresh(t *testing.T) {
	table := NewTable()
	now := time.Unix(100, 0).UTC()
	key := testKey("r1")
	if _, _, err := table.Apply(Upsert{Key: key, Generation: 2, QueryGeneration: 4, Sequence: 8, ExpiresAt: now.Add(time.Minute), At: now}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := table.Apply(Upsert{Key: key, Generation: 1, QueryGeneration: 4, Sequence: 99, ExpiresAt: now.Add(time.Hour), At: now}); !errors.Is(err, ErrStaleGeneration) {
		t.Fatalf("err=%v", err)
	}
	member, _ := table.Get(key)
	if member.ExpiresAt != now.Add(time.Minute) {
		t.Fatal("stale refresh extended lease")
	}
}

func TestQueryGenerationFencesDelayedRefresh(t *testing.T) {
	table := NewTable()
	now := time.Unix(100, 0).UTC()
	key := testKey("r1")
	if _, _, err := table.Apply(Upsert{Key: key, Generation: 2, QueryGeneration: 4, Sequence: 8, ExpiresAt: now.Add(time.Minute), At: now}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := table.Apply(Upsert{Key: key, Generation: 2, QueryGeneration: 3, Sequence: 9, ExpiresAt: now.Add(time.Hour), At: now}); !errors.Is(err, ErrStaleQuery) {
		t.Fatalf("err=%v", err)
	}
	member, _ := table.Get(key)
	if member.ExpiresAt != now.Add(time.Minute) {
		t.Fatal("stale query refresh extended lease")
	}
}

func TestExpireUsesExactFence(t *testing.T) {
	table := NewTable()
	now := time.Unix(100, 0).UTC()
	key := testKey("r1")
	_, _, _ = table.Apply(Upsert{Key: key, Generation: 1, QueryGeneration: 1, Sequence: 1, ExpiresAt: now.Add(time.Second), At: now})
	_, _, _ = table.Apply(Upsert{Key: key, Generation: 2, QueryGeneration: 2, Sequence: 2, ExpiresAt: now.Add(time.Minute), At: now.Add(time.Second)})
	removed, err := table.Expire(key, 1, 1, now.Add(2*time.Second))
	if err != nil || removed {
		t.Fatalf("old timer removed refresh: %v %v", removed, err)
	}
}

func TestSnapshotFailureLeavesPreviousFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "members.json")
	table := NewTable()
	now := time.Unix(100, 0).UTC()
	_, _, _ = table.Apply(Upsert{Key: testKey("r1"), Generation: 1, Sequence: 1, ExpiresAt: now.Add(time.Minute), At: now})
	store := SnapshotStore{Path: path}
	if err := store.Save(table, now); err != nil {
		t.Fatal(err)
	}
	before, _, _, err := store.Load(now, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	_, _, _ = table.Apply(Upsert{Key: testKey("r2"), Generation: 1, Sequence: 2, ExpiresAt: now.Add(time.Minute), At: now.Add(time.Second)})
	store.Fault = FaultAfterSync
	if err := store.Save(table, now.Add(time.Second)); err == nil {
		t.Fatal("fault did not fire")
	}
	after, _, _, err := (SnapshotStore{Path: path}).Load(now, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if len(before) != len(after) || before[0].Key != after[0].Key {
		t.Fatal("failed save replaced durable snapshot")
	}
}

func TestLoadLegacySnapshotRebasesLease(t *testing.T) {
	path := filepath.Join("..", "examples", "v1-members.json")
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	members, _, warnings, err := (SnapshotStore{Path: path}).Load(now, 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if len(members) != 3 || len(warnings) < 3 {
		t.Fatalf("members=%d warnings=%v", len(members), warnings)
	}
	for _, member := range members {
		if member.Key.Receiver == "" || member.Generation == 0 {
			t.Fatalf("legacy identity not migrated: %#v", member)
		}
		if member.ExpiresAt.After(now.Add(30 * time.Second)) {
			t.Fatal("legacy lease exceeded clamp")
		}
	}
}
