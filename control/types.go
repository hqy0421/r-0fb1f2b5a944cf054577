package control

import (
	"fmt"
	"net/netip"
	"time"
)

// Version identifies the on-wire control protocol. Version1 models the
// original any-source report. Version2 adds receiver identity, source lists,
// generation fencing, and multi-record transactions.
type Version uint8

const (
	Version1 Version = 1
	Version2 Version = 2
)

type RecordType uint8

const (
	RecordJoin RecordType = iota + 1
	RecordLeave
	RecordInclude
	RecordExclude
	RecordAllowSources
	RecordBlockSources
	RecordQueryResponse
)

func (t RecordType) String() string {
	switch t {
	case RecordJoin:
		return "join"
	case RecordLeave:
		return "leave"
	case RecordInclude:
		return "include"
	case RecordExclude:
		return "exclude"
	case RecordAllowSources:
		return "allow-sources"
	case RecordBlockSources:
		return "block-sources"
	case RecordQueryResponse:
		return "query-response"
	default:
		return fmt.Sprintf("record-%d", t)
	}
}

type Header struct {
	Version    Version
	Sequence   uint64
	Generation uint64
	Interface  string
	Receiver   string
	SentAt     time.Time
}

type Record struct {
	Type       RecordType
	Group      netip.Addr
	Sources    []netip.Addr
	Lease      time.Duration
	OpaqueType uint8
	Opaque     []byte
}

type Message struct {
	Header  Header
	Records []Record
}

type Receipt struct {
	Sequence   uint64
	Generation uint64
	Applied    int
	Duplicate  bool
	Warnings   []string
}

type DecodeError struct {
	Offset int
	Field  string
	Reason string
}

func (e *DecodeError) Error() string {
	return fmt.Sprintf("control frame at byte %d (%s): %s", e.Offset, e.Field, e.Reason)
}

func CloneMessage(in Message) Message {
	out := in
	out.Records = make([]Record, len(in.Records))
	for i, record := range in.Records {
		out.Records[i] = record
		out.Records[i].Sources = append([]netip.Addr(nil), record.Sources...)
		out.Records[i].Opaque = append([]byte(nil), record.Opaque...)
	}
	return out
}
