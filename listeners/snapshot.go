package listeners

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/netip"
	"os"
	"path/filepath"
	"sort"
	"time"
)

type SaveFault string

const (
	FaultNone        SaveFault = ""
	FaultAfterEncode SaveFault = "after-encode"
	FaultAfterSync   SaveFault = "after-sync"
)

type SnapshotStore struct {
	Path  string
	Fault SaveFault
}

func (s SnapshotStore) Save(table *Table, now time.Time) error {
	if s.Path == "" {
		return errors.New("snapshot path is required")
	}
	view := table.View(0)
	snapshot := Snapshot{Format: 3, SavedAt: now.UTC(), Revision: view.Revision}
	for _, member := range view.Members {
		remaining := int64(0)
		if !member.ExpiresAt.IsZero() && member.ExpiresAt.After(now) {
			remaining = member.ExpiresAt.Sub(now).Milliseconds()
		}
		persisted := PersistedMember{
			Interface: member.Key.Interface, Group: member.Key.Group.String(), Receiver: member.Key.Receiver,
			Generation: member.Generation, QueryGeneration: member.QueryGeneration,
			RemainingMS: remaining, ExpiresUnixMS: member.ExpiresAt.UnixMilli(),
			LastSequence: member.LastSequence, Reason: member.Reason,
		}
		for _, item := range SortedSourceLeases(member.SourceLeases) {
			leased := PersistedSourceLease{Source: item.Source.String()}
			if item.Expiry.IsZero() {
				leased.RemainingMS = 0
			} else if item.Expiry.After(now) {
				leased.RemainingMS = item.Expiry.Sub(now).Milliseconds()
			} else {
				leased.Expired = true
			}
			persisted.SourceLeases = append(persisted.SourceLeases, leased)
		}
		snapshot.Members = append(snapshot.Members, persisted)
	}
	encoded, err := json.MarshalIndent(snapshot, "", "  ")
	if err != nil {
		return err
	}
	encoded = append(encoded, '\n')
	if s.Fault == FaultAfterEncode {
		return errors.New("injected snapshot failure after encode")
	}
	dir := filepath.Dir(s.Path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	temp, err := os.CreateTemp(dir, ".groupferry-snapshot-*")
	if err != nil {
		return err
	}
	tempPath := temp.Name()
	committed := false
	defer func() {
		_ = temp.Close()
		if !committed {
			_ = os.Remove(tempPath)
		}
	}()
	if _, err := temp.Write(encoded); err != nil {
		return err
	}
	if err := temp.Sync(); err != nil {
		return err
	}
	if s.Fault == FaultAfterSync {
		return errors.New("injected snapshot failure after sync")
	}
	if err := temp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tempPath, s.Path); err != nil {
		return err
	}
	committed = true
	return syncDirectory(dir)
}

func (s SnapshotStore) Load(now time.Time, maxLegacyLease time.Duration) ([]Member, uint64, []string, error) {
	data, err := os.ReadFile(s.Path)
	if err != nil {
		return nil, 0, nil, err
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	var snapshot Snapshot
	if err := decoder.Decode(&snapshot); err != nil {
		return nil, 0, nil, fmt.Errorf("decode listener snapshot: %w", err)
	}
	if err := ensureEOF(decoder); err != nil {
		return nil, 0, nil, err
	}
	if snapshot.Format != 1 && snapshot.Format != 2 && snapshot.Format != 3 {
		return nil, 0, nil, fmt.Errorf("unsupported snapshot format %d", snapshot.Format)
	}
	warnings := make([]string, 0)
	members := make([]Member, 0, len(snapshot.Members))
	seen := make(map[Key]struct{}, len(snapshot.Members))
	for index, persisted := range snapshot.Members {
		group, err := netip.ParseAddr(persisted.Group)
		if err != nil || !group.IsMulticast() {
			return nil, 0, nil, fmt.Errorf("member %d has invalid multicast group", index)
		}
		receiver := persisted.Receiver
		generation := persisted.Generation
		if snapshot.Format == 1 {
			if receiver == "" {
				receiver = "legacy:" + persisted.Interface
			}
			if generation == 0 {
				generation = stableLegacyGeneration(persisted.Interface, group)
			}
			warnings = append(warnings, fmt.Sprintf("migrated v1 member %s/%s", persisted.Interface, group))
		}
		key := Key{Interface: persisted.Interface, Group: group.Unmap(), Receiver: receiver}
		if err := validateKey(key); err != nil {
			return nil, 0, nil, fmt.Errorf("member %d: %w", index, err)
		}
		if _, duplicate := seen[key]; duplicate {
			return nil, 0, nil, fmt.Errorf("duplicate restored member %s", key)
		}
		seen[key] = struct{}{}
		remaining := time.Duration(persisted.RemainingMS) * time.Millisecond
		if snapshot.Format == 1 {
			legacyRemaining := time.UnixMilli(persisted.ExpiresUnixMS).Sub(snapshot.SavedAt)
			if remaining <= 0 {
				remaining = legacyRemaining
			}
			if maxLegacyLease > 0 && remaining > maxLegacyLease {
				remaining = maxLegacyLease
				warnings = append(warnings, fmt.Sprintf("clamped legacy lease for %s", key))
			}
		}
		if remaining < 0 {
			remaining = 0
		}
		member := Member{
			Key: key, Generation: generation, QueryGeneration: persisted.QueryGeneration,
			LastSequence: persisted.LastSequence, LastChangedAt: now.UTC(), Reason: ReasonRestored,
		}
		if remaining > 0 {
			member.ExpiresAt = now.Add(remaining)
		}
		if snapshot.Format == 3 && len(persisted.SourceLeases) > 0 {
			member.SourceLeases = make(map[netip.Addr]time.Time, len(persisted.SourceLeases))
			for _, leased := range persisted.SourceLeases {
				source, err := netip.ParseAddr(leased.Source)
				if err != nil || !source.IsValid() || source.IsMulticast() || source.IsUnspecified() {
					return nil, 0, nil, fmt.Errorf("member %d has invalid leased source", index)
				}
				sourceRemaining := time.Duration(leased.RemainingMS) * time.Millisecond
				if sourceRemaining < 0 {
					sourceRemaining = 0
				}
				switch {
				case leased.Expired:
					// Restore a lapsed lease as already-in-the-past so it stays
					// inactive and does not fall back to the member lease.
					member.SourceLeases[source.Unmap()] = now.Add(-time.Millisecond)
				case sourceRemaining > 0:
					member.SourceLeases[source.Unmap()] = now.Add(sourceRemaining)
				}
			}
			if len(member.SourceLeases) == 0 {
				member.SourceLeases = nil
			}
		}
		members = append(members, member)
	}
	SortMembers(members)
	return members, snapshot.Revision, warnings, nil
}

func stableLegacyGeneration(interfaceName string, group netip.Addr) uint64 {
	var value uint64 = 1469598103934665603
	for _, b := range []byte(interfaceName + "\x00" + group.String()) {
		value ^= uint64(b)
		value *= 1099511628211
	}
	if value == 0 {
		return 1
	}
	return value
}

func syncDirectory(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

func ensureEOF(decoder *json.Decoder) error {
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		if err == nil {
			return errors.New("snapshot contains multiple JSON values")
		}
		return err
	}
	return nil
}

func SnapshotJSON(view View, now time.Time) ([]byte, error) {
	members := append([]Member(nil), view.Members...)
	SortMembers(members)
	snapshot := Snapshot{Format: 3, SavedAt: now.UTC(), Revision: view.Revision}
	for _, member := range members {
		persisted := PersistedMember{
			Interface: member.Key.Interface, Group: member.Key.Group.String(), Receiver: member.Key.Receiver,
			Generation: member.Generation, QueryGeneration: member.QueryGeneration,
			RemainingMS: max64(0, member.ExpiresAt.Sub(now).Milliseconds()), LastSequence: member.LastSequence, Reason: member.Reason,
		}
		for _, item := range SortedSourceLeases(member.SourceLeases) {
			leased := PersistedSourceLease{Source: item.Source.String()}
			if item.Expiry.IsZero() {
				leased.RemainingMS = 0
			} else if item.Expiry.After(now) {
				leased.RemainingMS = max64(0, item.Expiry.Sub(now).Milliseconds())
			} else {
				leased.Expired = true
			}
			persisted.SourceLeases = append(persisted.SourceLeases, leased)
		}
		snapshot.Members = append(snapshot.Members, persisted)
	}
	sort.Slice(snapshot.Members, func(i, j int) bool {
		left, right := snapshot.Members[i], snapshot.Members[j]
		return left.Interface+left.Group+left.Receiver < right.Interface+right.Group+right.Receiver
	})
	return json.MarshalIndent(snapshot, "", "  ")
}

func max64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}
