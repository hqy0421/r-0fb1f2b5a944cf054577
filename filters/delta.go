package filters

import (
	"errors"
	"net/netip"
	"time"

	"groupferry/control"
	"groupferry/listeners"
)

// ApplyRecord maps protocol record semantics to a complete source-filter rule.
// Allow/Block are deltas over the current rule, while Include/Exclude replace
// the mode and set. The returned rule is not committed until Engine.Set.
func ApplyRecord(member listeners.Member, current *Rule, header control.Header, record control.Record, at time.Time) (*Rule, error) {
	if record.OpaqueType != 0 {
		return current, nil
	}
	base := Rule{
		Key: member.Key, MemberGeneration: member.Generation, QueryGeneration: header.Generation,
		Sequence: header.Sequence, Mode: ModeExclude, ChangedAt: at,
	}
	if current != nil && current.MemberGeneration == member.Generation {
		base = CloneRule(*current)
		base.QueryGeneration = header.Generation
		base.Sequence = header.Sequence
		base.ChangedAt = at
	}
	switch record.Type {
	case control.RecordJoin:
		base.Mode = ModeExclude
		base.Sources = nil
	case control.RecordInclude:
		base.Mode = ModeInclude
		base.Sources = normalizeSources(record.Sources)
	case control.RecordExclude:
		base.Mode = ModeExclude
		base.Sources = normalizeSources(record.Sources)
	case control.RecordAllowSources:
		base.Sources = union(base.Sources, record.Sources)
	case control.RecordBlockSources:
		base.Sources = subtract(base.Sources, record.Sources)
	case control.RecordLeave:
		return nil, nil
	case control.RecordQueryResponse:
		// Query responses refresh membership without changing source semantics.
	default:
		return nil, errors.New("record does not define filter behavior")
	}
	return &base, nil
}

func union(left, right []netip.Addr) []netip.Addr {
	return normalizeSources(append(append([]netip.Addr(nil), left...), right...))
}

func subtract(left, right []netip.Addr) []netip.Addr {
	remove := make(map[netip.Addr]struct{}, len(right))
	for _, value := range right {
		remove[value.Unmap()] = struct{}{}
	}
	result := make([]netip.Addr, 0, len(left))
	for _, value := range left {
		if _, exists := remove[value.Unmap()]; !exists {
			result = append(result, value.Unmap())
		}
	}
	return normalizeSources(result)
}
