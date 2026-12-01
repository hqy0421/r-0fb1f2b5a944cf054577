package control

import (
	"bytes"
	"net/netip"
	"testing"
	"time"
)

func TestV2RoundTripPreservesUnknownRecord(t *testing.T) {
	message := Message{Header: Header{Version: Version2, Interface: "lab0", Receiver: "r1", Sequence: 9, Generation: 4, SentAt: time.Unix(1700000000, 0).UTC()}, Records: []Record{
		{Type: RecordInclude, Group: netip.MustParseAddr("239.1.2.3"), Sources: []netip.Addr{netip.MustParseAddr("192.0.2.2"), netip.MustParseAddr("192.0.2.1")}, Lease: 3 * time.Second},
		{OpaqueType: 99, Opaque: []byte{1, 3, 3, 7}},
	}}
	encoded, err := Encode(message)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := Decode(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if decoded.Header != message.Header {
		t.Fatalf("header mismatch: %#v", decoded.Header)
	}
	if got := decoded.Records[0].Sources; got[0].String() != "192.0.2.1" {
		t.Fatalf("sources not normalized: %v", got)
	}
	if decoded.Records[1].OpaqueType != 99 || !bytes.Equal(decoded.Records[1].Opaque, []byte{1, 3, 3, 7}) {
		t.Fatalf("opaque record lost: %#v", decoded.Records[1])
	}
	reencoded, err := Encode(decoded)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(encoded, reencoded) {
		t.Fatal("decode/encode changed canonical frame")
	}
}

func TestDecodeRejectsChecksumBeforeRecords(t *testing.T) {
	message := Message{Header: Header{Version: Version1, Interface: "lab0", Sequence: 1}, Records: []Record{{Type: RecordJoin, Group: netip.MustParseAddr("239.1.1.1")}}}
	encoded, err := Encode(message)
	if err != nil {
		t.Fatal(err)
	}
	encoded[len(encoded)-7] ^= 0xff
	if _, err := Decode(encoded); err == nil {
		t.Fatal("corrupt frame accepted")
	}
}

func TestV1AssignsLegacyReceiver(t *testing.T) {
	message := Message{Header: Header{Version: Version1, Interface: "if-a", Sequence: 2}, Records: []Record{{Type: RecordJoin, Group: netip.MustParseAddr("ff3e::8000")}}}
	encoded, err := Encode(message)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := Decode(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if decoded.Header.Receiver != "legacy-interface" {
		t.Fatalf("receiver=%q", decoded.Header.Receiver)
	}
}

func TestReplayGuardRecordsOnlyCommittedFrames(t *testing.T) {
	guard, err := NewReplayGuard(8)
	if err != nil {
		t.Fatal(err)
	}
	header := Header{Version: Version2, Interface: "lab0", Receiver: "r", Generation: 3, Sequence: 9}
	if got := guard.Decide(header); got != ReplayAccepted {
		t.Fatalf("decision=%s", got)
	}
	if got := guard.Decide(header); got != ReplayAccepted {
		t.Fatal("uncommitted frame became duplicate")
	}
	guard.Record(header)
	if got := guard.Decide(header); got != ReplayDuplicate {
		t.Fatalf("decision=%s", got)
	}
	if got := guard.Decide(Header{Version: Version2, Interface: "lab0", Receiver: "r", Generation: 2, Sequence: 99}); got != ReplayStaleGeneration {
		t.Fatalf("decision=%s", got)
	}
}
