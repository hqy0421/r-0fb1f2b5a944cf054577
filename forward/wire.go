package forward

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"net/netip"
	"time"
)

var dataMagic = [4]byte{'G', 'F', 'D', 'T'}

const maxDatagramPayload = 60 * 1024

// EncodeDatagram encodes the ingress envelope used by the non-privileged UDP
// data socket. The multicast group is metadata: the socket itself remains a
// loopback unicast socket so tests never require CAP_NET_RAW or host multicast.
func EncodeDatagram(datagram Datagram) ([]byte, error) {
	if datagram.ID == "" || len(datagram.ID) > 255 {
		return nil, errors.New("datagram ID length outside wire range")
	}
	if len(datagram.Interface) == 0 || len(datagram.Interface) > 255 {
		return nil, errors.New("interface length outside wire range")
	}
	if !datagram.Group.IsValid() || !datagram.Group.IsMulticast() {
		return nil, errors.New("group must be multicast")
	}
	if !datagram.Source.IsValid() || datagram.Source.IsMulticast() || datagram.Source.IsUnspecified() {
		return nil, errors.New("source must be unicast")
	}
	if len(datagram.Payload) > maxDatagramPayload {
		return nil, errors.New("payload exceeds UDP envelope limit")
	}
	var output bytes.Buffer
	output.Write(dataMagic[:])
	output.WriteByte(byte(len(datagram.Interface)))
	output.WriteString(datagram.Interface)
	output.WriteByte(byte(len(datagram.ID)))
	output.WriteString(datagram.ID)
	group := datagram.Group.As16()
	source := datagram.Source.As16()
	output.Write(group[:])
	output.Write(source[:])
	_ = binary.Write(&output, binary.BigEndian, uint32(len(datagram.Payload)))
	output.Write(datagram.Payload)
	_ = binary.Write(&output, binary.BigEndian, crc32.ChecksumIEEE(output.Bytes()))
	return output.Bytes(), nil
}

func DecodeDatagram(frame []byte, receivedAt time.Time) (Datagram, error) {
	if len(frame) < 4+1+1+16+16+4+4 {
		return Datagram{}, io.ErrUnexpectedEOF
	}
	if len(frame) > maxDatagramPayload+512 {
		return Datagram{}, errors.New("data frame too large")
	}
	want := binary.BigEndian.Uint32(frame[len(frame)-4:])
	if crc32.ChecksumIEEE(frame[:len(frame)-4]) != want {
		return Datagram{}, errors.New("data frame checksum mismatch")
	}
	r := bytes.NewReader(frame[:len(frame)-4])
	var magic [4]byte
	_, _ = io.ReadFull(r, magic[:])
	if magic != dataMagic {
		return Datagram{}, errors.New("invalid data frame magic")
	}
	interfaceName, err := readWireString(r)
	if err != nil {
		return Datagram{}, err
	}
	id, err := readWireString(r)
	if err != nil {
		return Datagram{}, err
	}
	var groupBytes, sourceBytes [16]byte
	if _, err = io.ReadFull(r, groupBytes[:]); err != nil {
		return Datagram{}, err
	}
	if _, err = io.ReadFull(r, sourceBytes[:]); err != nil {
		return Datagram{}, err
	}
	group, ok := netip.AddrFromSlice(groupBytes[:])
	if !ok || !group.IsMulticast() {
		return Datagram{}, errors.New("invalid data group")
	}
	source, ok := netip.AddrFromSlice(sourceBytes[:])
	if !ok || source.IsMulticast() || source.IsUnspecified() {
		return Datagram{}, errors.New("invalid data source")
	}
	var length uint32
	if err = binary.Read(r, binary.BigEndian, &length); err != nil {
		return Datagram{}, err
	}
	if int(length) > maxDatagramPayload || int(length) != r.Len() {
		return Datagram{}, errors.New("data payload length mismatch")
	}
	payload := make([]byte, int(length))
	_, _ = io.ReadFull(r, payload)
	return Datagram{ID: id, Interface: interfaceName, Group: group.Unmap(), Source: source.Unmap(), Payload: payload, ReceivedAt: receivedAt.UTC()}, nil
}

func readWireString(r *bytes.Reader) (string, error) {
	length, err := r.ReadByte()
	if err != nil {
		return "", err
	}
	if int(length) > r.Len() {
		return "", io.ErrUnexpectedEOF
	}
	data := make([]byte, int(length))
	_, _ = io.ReadFull(r, data)
	return string(data), nil
}
