package filters

import (
	"errors"
	"fmt"
	"net/netip"
	"sort"
	"sync"
	"time"

	"groupferry/listeners"
)

var (
	ErrMemberGeneration = errors.New("filter member generation does not match listener")
	ErrStaleRule        = errors.New("stale filter rule")
)

type Engine struct {
	mu             sync.RWMutex
	rules          map[listeners.Key]Rule
	planGeneration uint64
	lastPlans      map[PlanKey]Plan
}

func NewEngine() *Engine {
	return &Engine{rules: make(map[listeners.Key]Rule), lastPlans: make(map[PlanKey]Plan)}
}

func (e *Engine) Set(member listeners.Member, rule Rule) (bool, error) {
	if rule.Key != member.Key {
		return false, errors.New("filter key differs from member key")
	}
	if rule.Mode != ModeInclude && rule.Mode != ModeExclude {
		return false, errors.New("unknown source filter mode")
	}
	if rule.MemberGeneration != member.Generation || rule.QueryGeneration < member.QueryGeneration {
		return false, ErrMemberGeneration
	}
	for _, source := range rule.Sources {
		if !source.IsValid() || source.IsMulticast() || source.IsUnspecified() {
			return false, fmt.Errorf("invalid filter source %s", source)
		}
	}
	rule.Sources = normalizeSources(rule.Sources)
	if rule.ChangedAt.IsZero() {
		rule.ChangedAt = time.Now().UTC()
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	previous, exists := e.rules[rule.Key]
	if exists {
		if rule.MemberGeneration < previous.MemberGeneration ||
			(rule.MemberGeneration == previous.MemberGeneration && rule.QueryGeneration < previous.QueryGeneration) ||
			(rule.MemberGeneration == previous.MemberGeneration && rule.QueryGeneration == previous.QueryGeneration && rule.Sequence < previous.Sequence) {
			return false, ErrStaleRule
		}
		if equalRule(previous, rule) {
			return false, nil
		}
	}
	e.rules[rule.Key] = CloneRule(rule)
	return true, nil
}

func (e *Engine) Remove(key listeners.Key, generation uint64) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	rule, exists := e.rules[key]
	if !exists || rule.MemberGeneration > generation {
		return false
	}
	delete(e.rules, key)
	return true
}

func (e *Engine) Rule(key listeners.Key) (Rule, bool) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	rule, ok := e.rules[key]
	return CloneRule(rule), ok
}

func (e *Engine) Rules() []Rule {
	e.mu.RLock()
	defer e.mu.RUnlock()
	rules := make([]Rule, 0, len(e.rules))
	for _, rule := range e.rules {
		rules = append(rules, CloneRule(rule))
	}
	sort.Slice(rules, func(i, j int) bool { return rules[i].Key.String() < rules[j].Key.String() })
	return rules
}

func (e *Engine) Verdict(member listeners.Member, source netip.Addr) Verdict {
	source = source.Unmap()
	leaseExpiry, leased := member.SourceLeases[source]
	e.mu.RLock()
	rule, exists := e.rules[member.Key]
	e.mu.RUnlock()
	if !exists || rule.MemberGeneration != member.Generation || rule.QueryGeneration < member.QueryGeneration {
		return Verdict{
			Eligible: true, Reason: "any-source-member", RuleMode: ModeExclude,
			MemberGeneration: member.Generation, QueryGeneration: member.QueryGeneration,
			SourceLeased: leased, SourceExpiry: leaseExpiry,
		}
	}
	matched := contains(rule.Sources, source)
	verdict := Verdict{
		RuleMode: rule.Mode, MatchedSource: matched, MemberGeneration: rule.MemberGeneration,
		QueryGeneration: rule.QueryGeneration, Sequence: rule.Sequence,
		SourceLeased: leased, SourceExpiry: leaseExpiry,
	}
	if rule.Mode == ModeInclude {
		verdict.Eligible = matched
		if matched {
			verdict.Reason = "included-source"
		} else {
			verdict.Reason = "source-not-in-include-set"
		}
	} else {
		verdict.Eligible = !matched
		if matched {
			verdict.Reason = "excluded-source"
		} else {
			verdict.Reason = "source-not-in-exclude-set"
		}
	}
	return verdict
}

// evaluate is the single authority shared by BuildPlan and Explain, so a
// source set rendered into a published plan and the same set explained to an
// operator can never diverge. It layers member liveness and the per-source
// lease on top of the static include/exclude rule.
func (e *Engine) evaluate(member listeners.Member, source netip.Addr, now time.Time) Verdict {
	verdict := e.Verdict(member, source)
	if !member.Active(now) {
		verdict.Eligible = false
		verdict.Reason = "member-expired"
		return verdict
	}
	// Per-source leases are an SSM (include-mode) construct. Only an include
	// rule that holds an explicit lease for this source is gated by it; an
	// exclude/any-source member keeps using the member-wide lease alone so a
	// stale entry left by a prior include mode cannot block an admitted source.
	if verdict.RuleMode != ModeInclude {
		return verdict
	}
	if expiry, leased := member.SourceLeases[source.Unmap()]; leased {
		verdict.SourceLeased = true
		verdict.SourceExpiry = expiry
		if !expiry.IsZero() && !now.Before(expiry) {
			verdict.Eligible = false
			verdict.Reason = "source-lease-expired"
		}
	}
	return verdict
}

func (e *Engine) BuildPlan(interfaceName string, group, source netip.Addr, members []listeners.Member, now time.Time) Plan {
	key := PlanKey{Interface: interfaceName, Group: group.Unmap(), Source: source.Unmap()}
	recipients := make([]Recipient, 0)
	for _, member := range members {
		if member.Key.Interface != interfaceName || member.Key.Group != key.Group {
			continue
		}
		verdict := e.evaluate(member, key.Source, now)
		if verdict.Eligible {
			recipients = append(recipients, Recipient{Key: member.Key, Verdict: verdict})
		}
	}
	sort.Slice(recipients, func(i, j int) bool { return recipients[i].Key.Receiver < recipients[j].Key.Receiver })
	e.mu.Lock()
	e.planGeneration++
	plan := Plan{Generation: e.planGeneration, BuiltAt: now.UTC(), Key: key, Recipients: recipients}
	e.lastPlans[key] = ClonePlan(plan)
	e.mu.Unlock()
	return plan
}

func (e *Engine) Explain(interfaceName string, group, source netip.Addr, members []listeners.Member, now time.Time) []Recipient {
	result := make([]Recipient, 0)
	for _, member := range members {
		if member.Key.Interface != interfaceName || member.Key.Group != group.Unmap() {
			continue
		}
		verdict := e.evaluate(member, source.Unmap(), now)
		result = append(result, Recipient{Key: member.Key, Verdict: verdict})
	}
	sort.Slice(result, func(i, j int) bool { return result[i].Key.Receiver < result[j].Key.Receiver })
	return result
}

func (e *Engine) LastPlan(key PlanKey) (Plan, bool) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	plan, ok := e.lastPlans[key]
	return ClonePlan(plan), ok
}

func equalRule(left, right Rule) bool {
	if left.Key != right.Key || left.MemberGeneration != right.MemberGeneration || left.QueryGeneration != right.QueryGeneration || left.Sequence != right.Sequence || left.Mode != right.Mode || len(left.Sources) != len(right.Sources) {
		return false
	}
	for i := range left.Sources {
		if left.Sources[i] != right.Sources[i] {
			return false
		}
	}
	return true
}

func contains(values []netip.Addr, target netip.Addr) bool {
	index := sort.Search(len(values), func(i int) bool { return values[i].Compare(target) >= 0 })
	return index < len(values) && values[index] == target
}
