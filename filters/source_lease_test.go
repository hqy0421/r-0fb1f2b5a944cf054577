package filters

import (
	"net/netip"
	"testing"
	"time"

	"groupferry/listeners"
)

func leasedKey(receiver string) listeners.Key {
	return listeners.Key{Interface: "lab0", Group: netip.MustParseAddr("239.2.2.2"), Receiver: receiver}
}

func TestPlanAndExplainShareSourceSet(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	group := netip.MustParseAddr("239.2.2.2")
	a := netip.MustParseAddr("192.0.2.1")
	b := netip.MustParseAddr("192.0.2.2")
	key := leasedKey("r")
	// INCLUDE {a,b} with an independent lease per source.
	member := listeners.Member{
		Key: key, Generation: 1, ExpiresAt: now.Add(time.Hour),
		SourceLeases: map[netip.Addr]time.Time{
			a: now.Add(30 * time.Second),
			b: now.Add(60 * time.Second),
		},
	}
	engine := NewEngine()
	if _, err := engine.Set(member, Rule{Key: key, MemberGeneration: 1, Mode: ModeInclude, Sources: []netip.Addr{a, b}}); err != nil {
		t.Fatal(err)
	}
	members := []listeners.Member{member}
	// At t+40s source A's lease has lapsed but B is still live.
	at := now.Add(40 * time.Second)
	plan := engine.BuildPlan("lab0", group, a, members, at)
	explainA := engine.Explain("lab0", group, a, members, at)
	if len(plan.Recipients) != 0 {
		t.Fatalf("lapsed source A still in plan: %#v", plan.Recipients)
	}
	if len(explainA) != 1 || explainA[0].Verdict.Eligible || explainA[0].Verdict.Reason != "source-lease-expired" {
		t.Fatalf("explain disagrees with plan for A: %#v", explainA)
	}
	planB := engine.BuildPlan("lab0", group, b, members, at)
	explainB := engine.Explain("lab0", group, b, members, at)
	if len(planB.Recipients) != 1 {
		t.Fatalf("live source B missing from plan: %#v", planB.Recipients)
	}
	if len(explainB) != 1 || !explainB[0].Verdict.Eligible {
		t.Fatalf("explain disagrees with plan for B: %#v", explainB)
	}
}

func TestSourceWithoutLeaseInheritsMemberLease(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	group := netip.MustParseAddr("239.2.2.2")
	a := netip.MustParseAddr("192.0.2.1")
	key := leasedKey("legacy")
	// No SourceLeases map: restored legacy record.
	member := listeners.Member{Key: key, Generation: 1, ExpiresAt: now.Add(time.Minute)}
	engine := NewEngine()
	if _, err := engine.Set(member, Rule{Key: key, MemberGeneration: 1, Mode: ModeInclude, Sources: []netip.Addr{a}}); err != nil {
		t.Fatal(err)
	}
	plan := engine.BuildPlan("lab0", group, a, []listeners.Member{member}, now.Add(30*time.Second))
	if len(plan.Recipients) != 1 {
		t.Fatalf("legacy source should inherit member lease: %#v", plan.Recipients)
	}
	// Once the member lease lapses the source is excluded too.
	expired := member
	expired.ExpiresAt = now.Add(time.Minute)
	if got := engine.Explain("lab0", group, a, []listeners.Member{expired}, now.Add(time.Minute)); len(got) != 1 || got[0].Verdict.Reason != "member-expired" {
		t.Fatalf("member expiry not honored: %#v", got)
	}
}

func TestExcludeRuleDoesNotUseSourceLeaseGate(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	group := netip.MustParseAddr("239.2.2.2")
	blocked := netip.MustParseAddr("192.0.2.1")
	other := netip.MustParseAddr("192.0.2.9")
	key := leasedKey("ex")
	// EXCLUDE {blocked}; an entry in SourceLeases must not by itself gate a
	// source that the rule already admits, because excludes are not a
	// subscribed set. The map only matters for sources the member subscribed to.
	member := listeners.Member{Key: key, Generation: 1, ExpiresAt: now.Add(time.Hour), SourceLeases: map[netip.Addr]time.Time{blocked: now.Add(-time.Second)}}
	engine := NewEngine()
	if _, err := engine.Set(member, Rule{Key: key, MemberGeneration: 1, Mode: ModeExclude, Sources: []netip.Addr{blocked}}); err != nil {
		t.Fatal(err)
	}
	plan := engine.BuildPlan("lab0", group, other, []listeners.Member{member}, now)
	if len(plan.Recipients) != 1 {
		t.Fatalf("non-excluded source should be admitted regardless of lease map: %#v", plan.Recipients)
	}
}

func TestIncludeToExcludeStaleLeaseDoesNotBlock(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	group := netip.MustParseAddr("239.2.2.2")
	a := netip.MustParseAddr("192.0.2.1")
	key := leasedKey("flip")
	// Member previously held an INCLUDE lease for A that has since lapsed.
	member := listeners.Member{Key: key, Generation: 1, ExpiresAt: now.Add(time.Hour), SourceLeases: map[netip.Addr]time.Time{a: now.Add(-time.Second)}}
	engine := NewEngine()
	// It now switches to EXCLUDE with an empty block set: every source is
	// admitted by the member-wide lease, and the stale include lease is ignored.
	if _, err := engine.Set(member, Rule{Key: key, MemberGeneration: 1, Mode: ModeExclude, Sources: nil}); err != nil {
		t.Fatal(err)
	}
	plan := engine.BuildPlan("lab0", group, a, []listeners.Member{member}, now)
	if len(plan.Recipients) != 1 {
		t.Fatalf("stale include lease blocked an exclude-admitted source: %#v", plan.Recipients)
	}
	explain := engine.Explain("lab0", group, a, []listeners.Member{member}, now)
	if len(explain) != 1 || !explain[0].Verdict.Eligible {
		t.Fatalf("explain disagrees with plan after mode switch: %#v", explain)
	}
}
