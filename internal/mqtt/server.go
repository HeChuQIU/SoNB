package mqtt

import (
	"bufio"
	"errors"
	"io"
	"net"
	"strings"
	"sync"
)

type Server struct {
	config     Config
	reader     *bufio.Reader
	writer     *bufio.Writer
	conn       net.Conn
	broker     *Broker
	clientID   string
	subsMu     sync.RWMutex
	subscribed map[string]QoSLevel // topic -> qos
}

func NewServer(rw io.ReadWriter, config Config) *Server {
	return &Server{
		config:     config,
		reader:     bufio.NewReaderSize(rw, config.MaxRequestSize),
		writer:     bufio.NewWriterSize(rw, config.MaxRequestSize),
		subscribed: make(map[string]QoSLevel),
	}
}

func (s *Server) Connect() error {
	// nothing special here for single connection wrapper
	return nil
}

func (s *Server) Close() {
	if s.writer != nil {
		_ = s.writer.Flush()
	}
}

func (s *Server) ReceivePacket() (err error) {
	packetTypeByte, err := s.reader.ReadByte()
	if err != nil {
		return err
	}
	// high nibble indicates type with flags in low nibble
	ptype := PacketType((packetTypeByte & 0xF0) >> 4)
	if ptype < CONNECT || ptype > DISCONNECT {
		return errors.New("无效包类型")
	}

	// 读取剩余长度字段（最多4字节）
	var lengthBytes [4]byte
	count := 0
	for {
		if count >= 4 {
			return errors.New("剩余长度字段过长")
		}

		b, err := s.reader.ReadByte()
		if err != nil {
			return err
		}

		lengthBytes[count] = b
		count++

		// 检查最高位是否为0（表示结束）
		if (b & 0x80) == 0 {
			break
		}
	}

	// 解码剩余长度
	buf := lengthBytes[:count]
	remainingLength := DecodeLength(&buf)

	if int(remainingLength) > s.config.MaxRequestSize {
		return errors.New("包的长度过长")
	}
	// 读取剩余部分
	payload := make([]byte, remainingLength)
	if _, err := io.ReadFull(s.reader, payload); err != nil {
		return err
	}
	// Build full frame: first byte + remaining len varint + payload
	frame := make([]byte, 1+count+int(remainingLength))
	frame[0] = packetTypeByte
	copy(frame[1:], lengthBytes[:count])
	copy(frame[1+count:], payload)

	var pkt Packet
	if UnpackPacket(frame, &pkt) < 0 {
		return errors.New("无法解析MQTT报文")
	}

	// Dispatch
	switch ptype {
	case CONNECT:
		return s.handleConnect(&pkt)
	case PUBLISH:
		return s.handlePublish(&pkt)
	case SUBSCRIBE:
		return s.handleSubscribe(&pkt)
	case UNSUBSCRIBE:
		return s.handleUnsubscribe(&pkt)
	case PINGREQ:
		return s.handlePingreq()
	case DISCONNECT:
		return io.EOF
	default:
		// ignore others for now
		return nil
	}
}

// SetBroker attaches a shared broker to this connection server
func (s *Server) SetBroker(b *Broker) {
	s.broker = b
}

// Broker represents a minimal in-memory dispatcher
type Broker struct {
	mu    sync.RWMutex
	subs  map[string]map[*Server]QoSLevel // topic -> set of subscribers
}

func NewBroker() *Broker {
	return &Broker{subs: make(map[string]map[*Server]QoSLevel)}
}

func (b *Broker) subscribe(s *Server, topic string, qos QoSLevel) {
	b.mu.Lock()
	defer b.mu.Unlock()
	m, ok := b.subs[topic]
	if !ok {
		m = make(map[*Server]QoSLevel)
		b.subs[topic] = m
	}
	m[s] = qos
}

func (b *Broker) unsubscribe(s *Server, topic string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if m, ok := b.subs[topic]; ok {
		delete(m, s)
		if len(m) == 0 {
			delete(b.subs, topic)
		}
	}
}

func topicMatch(filter, topic string) bool {
	// Simple MQTT wildcard matching for + and #
	fsegs := strings.Split(filter, "/")
	tsegs := strings.Split(topic, "/")
	for i, fs := range fsegs {
		if fs == "#" {
			return true
		}
		if i >= len(tsegs) {
			return false
		}
		if fs == "+" {
			continue
		}
		if fs != tsegs[i] {
			return false
		}
	}
	return len(tsegs) == len(fsegs)
}

func (b *Broker) route(topic string, payload []byte, qos QoSLevel) {
	b.mu.RLock()
	var targets []struct{ s *Server; qos QoSLevel; filter string }
	for filter, set := range b.subs {
		if topicMatch(filter, topic) {
			for s, sq := range set {
				targets = append(targets, struct{ s *Server; qos QoSLevel; filter string }{s, sq, filter})
			}
		}
	}
	b.mu.RUnlock()
	for _, t := range targets {
		// send publish QoS0 to subscriber (downgrade to subscriber qos)
		hdr := Header{}
		hdr.Byte = PUBLISH_BYTE // QoS0 retain=false dup=false
		hdr.Bits.Type = PUBLISH
		hdr.Bits.QoS = AT_MOST_ONCE
		pub := &Publish{Header: hdr, Topic: []byte(topic), TopicLen: uint16(len(topic)), Payload: payload, PayloadLen: uint16(len(payload))}
		pkt := Packet{Publish: pub}
		frame := PackMqttPublish(&pkt)
		t.s.writer.Write(frame)
		t.s.writer.Flush()
	}
}

func (s *Server) handleConnect(pkt *Packet) error {
	// extract client id if present
	if len(pkt.Connect.Payload.ClientID) > 0 {
		s.clientID = string(pkt.Connect.Payload.ClientID)
	}
	// Reply CONNACK success
	hdr := Header{}
	hdr.Byte = CONNACK_BYTE
	hdr.Bits.Type = CONNACK
	connack := &Connack{Header: hdr}
	// SessionPresent false, rc 0
	connack.Flags.Byte = 0
	connack.Rc = 0
	frame := PackMqttConnack(&Packet{Connack: connack})
	if _, err := s.writer.Write(frame); err != nil {
		return err
	}
	return s.writer.Flush()
}

func (s *Server) handlePingreq() error {
	hdr := Header{}
	hdr.Byte = PINGRESP_BYTE
	hdr.Bits.Type = PINGRESP
	frame := PackMqttHeader(&hdr)
	if _, err := s.writer.Write(frame); err != nil {
		return err
	}
	return s.writer.Flush()
}

func (s *Server) handleSubscribe(pkt *Packet) error {
	if s.broker == nil {
		s.broker = NewBroker()
	}
	// register subs
	rcs := make([]byte, 0, pkt.Subscribe.TuplesLen)
	s.subsMu.Lock()
	for _, t := range pkt.Subscribe.Tuples {
		topic := string(t.Topic)
		qos := QoSLevel(t.QoS)
		s.subscribed[topic] = qos
		s.broker.subscribe(s, topic, qos)
		rcs = append(rcs, byte(qos))
	}
	s.subsMu.Unlock()
	// reply SUBACK
	hdr := Header{}
	hdr.Byte = SUBACK_BYTE
	hdr.Bits.Type = SUBACK
	suback := &Suback{Header: hdr, PktID: pkt.Subscribe.PktID, RcsLen: uint16(len(rcs)), Rcs: rcs}
	frame := PackMqttSuback(&Packet{Suback: suback})
	if _, err := s.writer.Write(frame); err != nil {
		return err
	}
	return s.writer.Flush()
}

func (s *Server) handleUnsubscribe(pkt *Packet) error {
	if s.broker == nil {
		s.broker = NewBroker()
	}
	s.subsMu.Lock()
	for _, t := range pkt.Unsubscribe.Tuples {
		topic := string(t.Topic)
		delete(s.subscribed, topic)
		s.broker.unsubscribe(s, topic)
	}
	s.subsMu.Unlock()
	// reply UNSUBACK
	hdr := Header{}
	hdr.Byte = UNSUBACK_BYTE
	hdr.Bits.Type = UNSUBACK
	ack := &Ack{Header: hdr, PktID: pkt.Unsubscribe.PktID}
	frame := PackMqttAck(&Packet{Ack: ack})
	if _, err := s.writer.Write(frame); err != nil {
		return err
	}
	return s.writer.Flush()
}

func (s *Server) handlePublish(pkt *Packet) error {
	// QoS1: send PUBACK
	if pkt.Publish.Header.Bits.QoS == AT_LEAST_ONCE {
		hdr := Header{}
		hdr.Byte = PUBACK_BYTE
		hdr.Bits.Type = PUBACK
		ack := &Ack{Header: hdr, PktID: pkt.Publish.PktID}
		frame := PackMqttAck(&Packet{Ack: ack})
		if _, err := s.writer.Write(frame); err != nil {
			return err
		}
		if err := s.writer.Flush(); err != nil {
			return err
		}
	}
	if s.broker != nil {
		s.broker.route(string(pkt.Publish.Topic), pkt.Publish.Payload, pkt.Publish.Header.Bits.QoS)
	}
	return nil
}
