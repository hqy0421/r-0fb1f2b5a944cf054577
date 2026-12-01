package control

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"net/netip"
	"time"
)

var magic = [4]byte{'G', 'F', 'R', 'Y'}

const (
	maxFrameBytes = 1 << 20
	maxRecords    = 4096
	maxSources    = 4096
)

// Encode writes a deterministic, length-delimited control frame. Unknown v2
// records are retained byte-for-byte so a read/write cycle does not discard a
// capability introduced by a newer sender.
func Encode(message Message) ([]byte, error) {
	message = Normalize(message)
	if err := Validate(message); err != nil {
		return nil, err
	}
	var payload bytes.Buffer
	payload.Write(magic[:])
	payload.WriteByte(byte(message.Header.Version))
	payload.WriteByte(0)
	_ = binary.Write(&payload, binary.BigEndian, uint16(len(message.Records)))
	_ = binary.Write(&payload, binary.BigEndian, message.Header.Sequence)
	if message.Header.Version >= Version2 {
		_ = binary.Write(&payload, binary.BigEndian, message.Header.Generation)
		_ = binary.Write(&payload, binary.BigEndian, message.Header.SentAt.UnixMilli())
		if err := writeString(&payload, message.Header.Interface); err != nil {
			return nil, err
		}
		if err := writeString(&payload, message.Header.Receiver); err != nil {
			return nil, err
		}
	} else {
		if err := writeString(&payload, message.Header.Interface); err != nil {
			return nil, err
		}
	}
	for _, record := range message.Records {
		if err := encodeRecord(&payload, message.Header.Version, record); err != nil {
			return nil, err
		}
	}
	checksum := crc32.ChecksumIEEE(payload.Bytes())
	_ = binary.Write(&payload, binary.BigEndian, checksum)
	if payload.Len() > maxFrameBytes {
		return nil, fmt.Errorf("control frame exceeds %d bytes", maxFrameBytes)
	}
	return payload.Bytes(), nil
}

func encodeRecord(dst *bytes.Buffer, version Version, record Record) error {
	dst.WriteByte(byte(record.Type))
	if record.OpaqueType != 0 {
		dst.Bytes()[dst.Len()-1] = record.OpaqueType
	}
	var body bytes.Buffer
	if record.OpaqueType != 0 {
		body.Write(record.Opaque)
	} else {
		group := record.Group.As16()
		body.Write(group[:])
		if version >= Version2 {
			_ = binary.Write(&body, binary.BigEndian, uint32(record.Lease/time.Millisecond))
			_ = binary.Write(&body, binary.BigEndian, uint16(len(record.Sources)))
			for _, source := range record.Sources {
				encoded := source.As16()
				body.Write(encoded[:])
			}
		}
	}
	if body.Len() > 65535 {
		return errors.New("record body exceeds wire length")
	}
	_ = binary.Write(dst, binary.BigEndian, uint16(body.Len()))
	dst.Write(body.Bytes())
	return nil
}

// Decode validates the checksum before exposing any record. Callers can
// therefore apply the returned transaction atomically rather than partially
// accepting a corrupt trailing record.
func Decode(frame []byte) (Message, error) {
	if len(frame) < 4+1+1+2+8+2+4 {
		return Message{}, &DecodeError{Offset: 0, Field: "frame", Reason: "too short"}
	}
	if len(frame) > maxFrameBytes {
		return Message{}, &DecodeError{Offset: 0, Field: "frame", Reason: "too large"}
	}
	want := binary.BigEndian.Uint32(frame[len(frame)-4:])
	got := crc32.ChecksumIEEE(frame[:len(frame)-4])
	if want != got {
		return Message{}, &DecodeError{Offset: len(frame) - 4, Field: "checksum", Reason: "mismatch"}
	}
	r := bytes.NewReader(frame[:len(frame)-4])
	var gotMagic [4]byte
	_, _ = io.ReadFull(r, gotMagic[:])
	if gotMagic != magic {
		return Message{}, &DecodeError{Offset: 0, Field: "magic", Reason: "not a GroupFerry frame"}
	}
	versionByte, _ := r.ReadByte()
	version := Version(versionByte)
	if version != Version1 && version != Version2 {
		return Message{}, &DecodeError{Offset: 4, Field: "version", Reason: fmt.Sprintf("unsupported %d", version)}
	}
	_, _ = r.ReadByte() // flags reserved for compatible extensions.
	var recordCount uint16
	var sequence uint64
	_ = binary.Read(r, binary.BigEndian, &recordCount)
	_ = binary.Read(r, binary.BigEndian, &sequence)
	if int(recordCount) > maxRecords {
		return Message{}, &DecodeError{Offset: 6, Field: "record-count", Reason: "limit exceeded"}
	}
	message := Message{Header: Header{Version: version, Sequence: sequence}}
	if version >= Version2 {
		var sentMillis int64
		_ = binary.Read(r, binary.BigEndian, &message.Header.Generation)
		_ = binary.Read(r, binary.BigEndian, &sentMillis)
		message.Header.SentAt = time.UnixMilli(sentMillis).UTC()
		var err error
		if message.Header.Interface, err = readString(r); err != nil {
			return Message{}, decodeWrap(frame, r, "interface", err)
		}
		if message.Header.Receiver, err = readString(r); err != nil {
			return Message{}, decodeWrap(frame, r, "receiver", err)
		}
	} else {
		var err error
		if message.Header.Interface, err = readString(r); err != nil {
			return Message{}, decodeWrap(frame, r, "interface", err)
		}
		message.Header.Receiver = "legacy-interface"
	}
	message.Records = make([]Record, 0, recordCount)
	for i := 0; i < int(recordCount); i++ {
		record, err := decodeRecord(r, version)
		if err != nil {
			return Message{}, decodeWrap(frame, r, fmt.Sprintf("record[%d]", i), err)
		}
		message.Records = append(message.Records, record)
	}
	if r.Len() != 0 {
		return Message{}, &DecodeError{Offset: len(frame) - 4 - r.Len(), Field: "trailing-data", Reason: "unexpected bytes"}
	}
	if err := Validate(message); err != nil {
		return Message{}, err
	}
	return message, nil
}

func decodeRecord(r *bytes.Reader, version Version) (Record, error) {
	recordType, err := r.ReadByte()
	if err != nil {
		return Record{}, err
	}
	var length uint16
	if err := binary.Read(r, binary.BigEndian, &length); err != nil {
		return Record{}, err
	}
	if int(length) > r.Len() {
		return Record{}, io.ErrUnexpectedEOF
	}
	body := make([]byte, int(length))
	_, _ = io.ReadFull(r, body)
	if !knownRecordType(RecordType(recordType)) {
		if version == Version1 {
			return Record{}, fmt.Errorf("v1 unknown record type %d", recordType)
		}
		return Record{OpaqueType: recordType, Opaque: body}, nil
	}
	minimum := 16
	if version >= Version2 {
		minimum = 22
	}
	if len(body) < minimum {
		return Record{}, io.ErrUnexpectedEOF
	}
	group, ok := netip.AddrFromSlice(body[:16])
	if !ok {
		return Record{}, errors.New("invalid group address")
	}
	record := Record{Type: RecordType(recordType), Group: group.Unmap()}
	if version == Version1 {
		if len(body) != 16 {
			return Record{}, errors.New("v1 record has trailing fields")
		}
		return record, nil
	}
	record.Lease = time.Duration(binary.BigEndian.Uint32(body[16:20])) * time.Millisecond
	sourceCount := int(binary.BigEndian.Uint16(body[20:22]))
	if sourceCount > maxSources || len(body) != 22+sourceCount*16 {
		return Record{}, errors.New("source count does not match record length")
	}
	for pos := 22; pos < len(body); pos += 16 {
		source, ok := netip.AddrFromSlice(body[pos : pos+16])
		if !ok {
			return Record{}, errors.New("invalid source address")
		}
		record.Sources = append(record.Sources, source.Unmap())
	}
	return record, nil
}

func writeString(dst *bytes.Buffer, value string) error {
	if len(value) > 255 {
		return errors.New("wire string exceeds 255 bytes")
	}
	dst.WriteByte(byte(len(value)))
	dst.WriteString(value)
	return nil
}

func readString(r *bytes.Reader) (string, error) {
	length, err := r.ReadByte()
	if err != nil {
		return "", err
	}
	if int(length) > r.Len() {
		return "", io.ErrUnexpectedEOF
	}
	buf := make([]byte, int(length))
	_, _ = io.ReadFull(r, buf)
	return string(buf), nil
}

func decodeWrap(frame []byte, r *bytes.Reader, field string, err error) error {
	return &DecodeError{Offset: len(frame) - 4 - r.Len(), Field: field, Reason: err.Error()}
}

func knownRecordType(t RecordType) bool {
	return t >= RecordJoin && t <= RecordQueryResponse
}
