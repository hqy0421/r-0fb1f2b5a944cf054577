package control

import (
	"errors"
	"fmt"
	"net/netip"
	"sort"
	"strings"
	"time"
)

func Validate(message Message) error {
	if message.Header.Version != Version1 && message.Header.Version != Version2 {
		return errors.New("unsupported control protocol version")
	}
	if strings.TrimSpace(message.Header.Interface) == "" {
		return errors.New("interface is required")
	}
	if message.Header.Version >= Version2 && strings.TrimSpace(message.Header.Receiver) == "" {
		return errors.New("v2 receiver is required")
	}
	if len(message.Records) == 0 || len(message.Records) > maxRecords {
		return errors.New("control message record count outside supported range")
	}
	for index, record := range message.Records {
		if err := validateRecord(message.Header.Version, record); err != nil {
			return fmt.Errorf("record %d: %w", index, err)
		}
	}
	return nil
}

func validateRecord(version Version, record Record) error {
	if record.OpaqueType != 0 {
		if version < Version2 {
			return errors.New("opaque records require v2")
		}
		if knownRecordType(RecordType(record.OpaqueType)) {
			return errors.New("opaque record uses a known type")
		}
		return nil
	}
	if !knownRecordType(record.Type) {
		return errors.New("unknown record type")
	}
	if !record.Group.IsValid() || !record.Group.IsMulticast() {
		return errors.New("group must be a multicast address")
	}
	if version == Version1 && len(record.Sources) != 0 {
		return errors.New("v1 cannot carry sources")
	}
	if record.Lease < 0 || record.Lease > 24*time.Hour {
		return errors.New("lease outside supported range")
	}
	if len(record.Sources) > maxSources {
		return errors.New("too many sources")
	}
	seen := make(map[netip.Addr]struct{}, len(record.Sources))
	for _, source := range record.Sources {
		if !source.IsValid() || source.IsUnspecified() || source.IsMulticast() {
			return fmt.Errorf("invalid unicast source %s", source)
		}
		source = source.Unmap()
		if _, exists := seen[source]; exists {
			return fmt.Errorf("duplicate source %s", source)
		}
		seen[source] = struct{}{}
	}
	if record.Type == RecordJoin || record.Type == RecordLeave {
		if len(record.Sources) != 0 {
			return errors.New("join/leave cannot carry source list")
		}
	}
	return nil
}

func Normalize(message Message) Message {
	out := CloneMessage(message)
	for i := range out.Records {
		for j := range out.Records[i].Sources {
			out.Records[i].Sources[j] = out.Records[i].Sources[j].Unmap()
		}
		sort.Slice(out.Records[i].Sources, func(a, b int) bool {
			return out.Records[i].Sources[a].Compare(out.Records[i].Sources[b]) < 0
		})
	}
	return out
}
