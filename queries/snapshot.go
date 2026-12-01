package queries

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"os"
	"path/filepath"
	"time"

	"groupferry/listeners"
)

type persistedQuery struct {
	ID           uint64 `json:"id"`
	Kind         Kind   `json:"kind"`
	Interface    string `json:"interface"`
	Group        string `json:"group,omitempty"`
	Receiver     string `json:"receiver,omitempty"`
	Source       string `json:"source,omitempty"`
	Generation   uint64 `json:"generation"`
	Attempt      int    `json:"attempt,omitempty"`
	DueInMS      int64  `json:"due_in_ms"`
	DeadlineInMS int64  `json:"deadline_in_ms"`
	Cause        string `json:"cause"`
	MemberFence  uint64 `json:"member_fence,omitempty"`
}
type schedulerSnapshot struct {
	Format      int               `json:"format"`
	SavedAt     time.Time         `json:"saved_at"`
	NextID      uint64            `json:"next_id"`
	Generations map[string]uint64 `json:"generations"`
	Queries     []persistedQuery  `json:"queries"`
}

func (s *Scheduler) Save(path string) error {
	if path == "" {
		return errors.New("query snapshot path is required")
	}
	now := s.clock.Now()
	s.mu.Lock()
	snapshot := schedulerSnapshot{Format: 1, SavedAt: now, NextID: s.nextID, Generations: make(map[string]uint64, len(s.generations))}
	for key, value := range s.generations {
		snapshot.Generations[key] = value
	}
	for _, entry := range s.byID {
		if entry.cancelled {
			continue
		}
		query := entry.query
		group := ""
		if query.Group.IsValid() {
			group = query.Group.String()
		}
		snapshot.Queries = append(snapshot.Queries, persistedQuery{ID: query.ID, Kind: query.Kind, Interface: query.Interface, Group: group, Receiver: query.Receiver, Source: query.Source.String(), Generation: query.Generation, Attempt: query.Attempt, DueInMS: maxMillis(query.DueAt.Sub(now)), DeadlineInMS: maxMillis(query.Deadline.Sub(now)), Cause: query.Cause, MemberFence: query.MemberFence})
	}
	s.mu.Unlock()
	encoded, err := json.MarshalIndent(snapshot, "", "  ")
	if err != nil {
		return err
	}
	encoded = append(encoded, '\n')
	if err = os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	temp, err := os.CreateTemp(filepath.Dir(path), ".queries-*")
	if err != nil {
		return err
	}
	name := temp.Name()
	defer os.Remove(name)
	if _, err = temp.Write(encoded); err != nil {
		temp.Close()
		return err
	}
	if err = temp.Sync(); err != nil {
		temp.Close()
		return err
	}
	if err = temp.Close(); err != nil {
		return err
	}
	return os.Rename(name, path)
}

func (s *Scheduler) Load(path string) ([]string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var snapshot schedulerSnapshot
	if err = json.Unmarshal(data, &snapshot); err != nil {
		return nil, err
	}
	if snapshot.Format != 1 {
		return nil, fmt.Errorf("unsupported query snapshot %d", snapshot.Format)
	}
	now := s.clock.Now()
	nextQueue := make(queue, 0, len(snapshot.Queries))
	nextByID := make(map[uint64]*item, len(snapshot.Queries))
	nextBySourceExpiry := make(map[string]uint64)
	warnings := make([]string, 0)
	for index, persisted := range snapshot.Queries {
		var group netip.Addr
		if persisted.Group != "" {
			group, err = netip.ParseAddr(persisted.Group)
			if err != nil || !group.IsMulticast() {
				return nil, fmt.Errorf("query %d invalid group", index)
			}
		}
		var source netip.Addr
		if persisted.Source != "" {
			source, err = netip.ParseAddr(persisted.Source)
			if err != nil || !source.IsValid() || source.IsMulticast() || source.IsUnspecified() {
				return nil, fmt.Errorf("query %d invalid source", index)
			}
			source = source.Unmap()
		}
		due := now.Add(time.Duration(persisted.DueInMS) * time.Millisecond)
		deadline := now.Add(time.Duration(persisted.DeadlineInMS) * time.Millisecond)
		if persisted.DeadlineInMS == 0 && persisted.Kind == KindLastMember {
			warnings = append(warnings, fmt.Sprintf("dropped expired last-member query %d", persisted.ID))
			continue
		}
		query := Query{ID: persisted.ID, Kind: persisted.Kind, Interface: persisted.Interface, Group: group.Unmap(), Receiver: persisted.Receiver, Source: source, Generation: persisted.Generation, Attempt: persisted.Attempt, DueAt: due, Deadline: deadline, Cause: persisted.Cause, MemberFence: persisted.MemberFence}
		entry := &item{query: query, index: len(nextQueue)}
		nextQueue = append(nextQueue, entry)
		nextByID[query.ID] = entry
		if query.Kind == kindSourceExpiry {
			nextBySourceExpiry[sourceExpiryScope(listeners.Key{Interface: query.Interface, Group: query.Group, Receiver: query.Receiver}, query.Source)] = query.ID
		}
	}
	s.mu.Lock()
	s.queue = nextQueue
	heapInit(&s.queue)
	s.byID = nextByID
	s.bySourceExpiry = nextBySourceExpiry
	s.byScope = make(map[string]uint64)
	s.generations = make(map[string]uint64, len(snapshot.Generations))
	for key, value := range snapshot.Generations {
		s.generations[key] = value
	}
	s.nextID = snapshot.NextID
	s.mu.Unlock()
	return warnings, nil
}

func heapInit(q *queue) {
	for index := len(*q)/2 - 1; index >= 0; index-- {
		siftDown(*q, index, len(*q))
	}
}
func siftDown(q queue, root, end int) {
	for {
		child := 2*root + 1
		if child >= end {
			return
		}
		if child+1 < end && q.Less(child+1, child) {
			child++
		}
		if !q.Less(child, root) {
			return
		}
		q.Swap(root, child)
		root = child
	}
}
func maxMillis(duration time.Duration) int64 {
	if duration <= 0 {
		return 0
	}
	return duration.Milliseconds()
}
