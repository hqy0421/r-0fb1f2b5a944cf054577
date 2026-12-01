package filters

import (
	"net/netip"
	"sort"
	"time"

	"groupferry/listeners"
)

type Mode string

const (
	ModeInclude Mode = "include"
	ModeExclude Mode = "exclude"
)

type Rule struct {
	Key              listeners.Key
	MemberGeneration uint64
	QueryGeneration  uint64
	Sequence         uint64
	Mode             Mode
	Sources          []netip.Addr
	ChangedAt        time.Time
}

type Verdict struct {
	Eligible         bool
	Reason           string
	RuleMode         Mode
	MatchedSource    bool
	SourceLeased     bool
	SourceExpiry     time.Time
	MemberGeneration uint64
	QueryGeneration  uint64
	Sequence         uint64
}

type Recipient struct {
	Key     listeners.Key
	Verdict Verdict
}

type PlanKey struct {
	Interface string
	Group     netip.Addr
	Source    netip.Addr
}

type Plan struct {
	Generation uint64
	BuiltAt    time.Time
	Key        PlanKey
	Recipients []Recipient
}

func CloneRule(rule Rule) Rule {
	out := rule
	out.Sources = append([]netip.Addr(nil), rule.Sources...)
	return out
}

func ClonePlan(plan Plan) Plan {
	out := plan
	out.Recipients = append([]Recipient(nil), plan.Recipients...)
	return out
}

func normalizeSources(sources []netip.Addr) []netip.Addr {
	result := make([]netip.Addr, 0, len(sources))
	seen := make(map[netip.Addr]struct{}, len(sources))
	for _, source := range sources {
		source = source.Unmap()
		if _, ok := seen[source]; ok {
			continue
		}
		seen[source] = struct{}{}
		result = append(result, source)
	}
	sort.Slice(result, func(i, j int) bool { return result[i].Compare(result[j]) < 0 })
	return result
}
