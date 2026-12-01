package filters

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

type persistedRule struct {
	Interface        string    `json:"interface"`
	Group            string    `json:"group"`
	Receiver         string    `json:"receiver"`
	MemberGeneration uint64    `json:"member_generation"`
	QueryGeneration  uint64    `json:"query_generation"`
	Sequence         uint64    `json:"sequence"`
	Mode             Mode      `json:"mode"`
	Sources          []string  `json:"sources"`
	ChangedAt        time.Time `json:"changed_at"`
}
type ruleSnapshot struct {
	Format  int             `json:"format"`
	SavedAt time.Time       `json:"saved_at"`
	Rules   []persistedRule `json:"rules"`
}

func (e *Engine) Save(path string, now time.Time) error {
	if path == "" {
		return errors.New("filter snapshot path is required")
	}
	snapshot := ruleSnapshot{Format: 1, SavedAt: now.UTC()}
	for _, rule := range e.Rules() {
		item := persistedRule{Interface: rule.Key.Interface, Group: rule.Key.Group.String(), Receiver: rule.Key.Receiver, MemberGeneration: rule.MemberGeneration, QueryGeneration: rule.QueryGeneration, Sequence: rule.Sequence, Mode: rule.Mode, ChangedAt: rule.ChangedAt}
		for _, source := range rule.Sources {
			item.Sources = append(item.Sources, source.String())
		}
		snapshot.Rules = append(snapshot.Rules, item)
	}
	encoded, err := json.MarshalIndent(snapshot, "", "  ")
	if err != nil {
		return err
	}
	encoded = append(encoded, '\n')
	if err = os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	temp, err := os.CreateTemp(filepath.Dir(path), ".filters-*")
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

func (e *Engine) Load(path string, members []listeners.Member) ([]string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var snapshot ruleSnapshot
	if err = json.Unmarshal(data, &snapshot); err != nil {
		return nil, err
	}
	if snapshot.Format != 1 {
		return nil, fmt.Errorf("unsupported filter snapshot %d", snapshot.Format)
	}
	memberByKey := make(map[listeners.Key]listeners.Member, len(members))
	for _, member := range members {
		memberByKey[member.Key] = member
	}
	warnings := make([]string, 0)
	next := make(map[listeners.Key]Rule)
	for index, item := range snapshot.Rules {
		group, err := netip.ParseAddr(item.Group)
		if err != nil || !group.IsMulticast() {
			return nil, fmt.Errorf("rule %d has invalid group", index)
		}
		key := listeners.Key{Interface: item.Interface, Group: group.Unmap(), Receiver: item.Receiver}
		member, exists := memberByKey[key]
		if !exists {
			warnings = append(warnings, "dropped orphan filter "+key.String())
			continue
		}
		sources := make([]netip.Addr, 0, len(item.Sources))
		for _, text := range item.Sources {
			source, err := netip.ParseAddr(text)
			if err != nil || source.IsMulticast() {
				return nil, fmt.Errorf("rule %d has invalid source", index)
			}
			sources = append(sources, source.Unmap())
		}
		rule := Rule{Key: key, MemberGeneration: item.MemberGeneration, QueryGeneration: item.QueryGeneration, Sequence: item.Sequence, Mode: item.Mode, Sources: sources, ChangedAt: item.ChangedAt}
		if rule.MemberGeneration != member.Generation {
			warnings = append(warnings, "dropped generation-mismatched filter "+key.String())
			continue
		}
		next[key] = CloneRule(rule)
	}
	e.mu.Lock()
	e.rules = next
	e.lastPlans = make(map[PlanKey]Plan)
	e.mu.Unlock()
	return warnings, nil
}
