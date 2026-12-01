package filters

import (
	"net/netip"
	"testing"
	"time"

	"groupferry/listeners"
)

func TestIncludeExcludeProduceDifferentRecipients(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	group := netip.MustParseAddr("239.2.2.2")
	a := netip.MustParseAddr("192.0.2.1")
	b := netip.MustParseAddr("192.0.2.2")
	m1 := listeners.Member{Key: listeners.Key{Interface: "lab0", Group: group, Receiver: "include"}, Generation: 1, ExpiresAt: now.Add(time.Minute)}
	m2 := listeners.Member{Key: listeners.Key{Interface: "lab0", Group: group, Receiver: "exclude"}, Generation: 1, ExpiresAt: now.Add(time.Minute)}
	engine := NewEngine()
	if _, err := engine.Set(m1, Rule{Key: m1.Key, MemberGeneration: 1, Mode: ModeInclude, Sources: []netip.Addr{a}}); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Set(m2, Rule{Key: m2.Key, MemberGeneration: 1, Mode: ModeExclude, Sources: []netip.Addr{a}}); err != nil {
		t.Fatal(err)
	}
	planA := engine.BuildPlan("lab0", group, a, []listeners.Member{m1, m2}, now)
	if len(planA.Recipients) != 1 || planA.Recipients[0].Key.Receiver != "include" {
		t.Fatalf("a recipients=%v", planA.Recipients)
	}
	planB := engine.BuildPlan("lab0", group, b, []listeners.Member{m1, m2}, now)
	if len(planB.Recipients) != 1 || planB.Recipients[0].Key.Receiver != "exclude" {
		t.Fatalf("b recipients=%v", planB.Recipients)
	}
}

func TestNewMemberGenerationCannotInheritRule(t *testing.T) {
	group := netip.MustParseAddr("239.2.2.2")
	source := netip.MustParseAddr("192.0.2.1")
	engine := NewEngine()
	key := listeners.Key{Interface: "lab0", Group: group, Receiver: "r"}
	old := listeners.Member{Key: key, Generation: 1}
	newer := listeners.Member{Key: key, Generation: 2}
	_, _ = engine.Set(old, Rule{Key: key, MemberGeneration: 1, Mode: ModeInclude, Sources: []netip.Addr{source}})
	verdict := engine.Verdict(newer, source)
	if !verdict.Eligible || verdict.Reason != "any-source-member" {
		t.Fatalf("new generation inherited rule: %#v", verdict)
	}
}
