package mqtt

const (
	// Remaining length for ACK/CONNACK payload is 2 bytes typically
	MQTT_HEADER_LEN = 2
	// total bytes for fixed header + remaining length (1 byte) + 2-byte variable/payload
	// we will allocate exact sizes in packers instead of relying on this constant length
	MQTT_ACK_LEN = 4
)

// Stub bytes, useful for generic replies, these represent the first byte in
// the fixed header
const (
	CONNACK_BYTE  = 0x20
	PUBLISH_BYTE  = 0x30
	PUBACK_BYTE   = 0x40
	PUBREC_BYTE   = 0x50
	PUBREL_BYTE   = 0x60
	PUBCOMP_BYTE  = 0x70
	SUBACK_BYTE   = 0x90
	UNSUBACK_BYTE = 0xB0
	PINGRESP_BYTE = 0xD0
)

// Message types
type PacketType uint8

const (
	CONNECT     PacketType = 1
	CONNACK     PacketType = 2
	PUBLISH     PacketType = 3
	PUBACK      PacketType = 4
	PUBREC      PacketType = 5
	PUBREL      PacketType = 6
	PUBCOMP     PacketType = 7
	SUBSCRIBE   PacketType = 8
	SUBACK      PacketType = 9
	UNSUBSCRIBE PacketType = 10
	UNSUBACK    PacketType = 11
	PINGREQ     PacketType = 12
	PINGRESP    PacketType = 13
	DISCONNECT  PacketType = 14
)

type QoSLevel uint8

const (
	AT_MOST_ONCE  QoSLevel = 0
	AT_LEAST_ONCE QoSLevel = 1
	EXACTLY_ONCE  QoSLevel = 2
)

type Header struct {
	Byte byte
	Bits struct {
		Retain bool
		QoS    QoSLevel
		Dup    bool
		Type   PacketType
	}
}

type Connect struct {
	Header Header
	Flags  struct {
		Byte byte
		Bits struct {
			Reserved     bool
			CleanSession bool
			Will         bool
			WillQoS      QoSLevel
			WillRetain   bool
			Password     bool
			Username     bool
		}
	}
	Payload struct {
		Keepalive   uint16
		ClientID    []byte
		Username    []byte
		Password    []byte
		WillTopic   []byte
		WillMessage []byte
	}
}

type Connack struct {
	Header Header
	Flags  struct {
		Byte byte
		Bits struct {
			SessionPresent bool
			Reserved       uint8 // 7 bits
		}
	}
	Rc byte
}

type Subscribe struct {
	Header    Header
	PktID     uint16
	TuplesLen uint16
	Tuples    []struct {
		TopicLen uint16
		Topic    []byte
		QoS      uint
	}
}

type Unsubscribe struct {
	Header    Header
	PktID     uint16
	TuplesLen uint16
	Tuples    []struct {
		TopicLen uint16
		Topic    []byte
	}
}

type Suback struct {
	Header Header
	PktID  uint16
	RcsLen uint16
	Rcs    []byte
}

type Publish struct {
	Header     Header
	PktID      uint16
	TopicLen   uint16
	Topic      []byte
	PayloadLen uint16
	Payload    []byte
}

type Ack struct {
	Header Header
	PktID  uint16
}

type Puback Ack
type Pubrec Ack
type Pubrel Ack
type Pubcomp Ack
type Unsuback Ack

type Pingreq Header
type Pingresp Header
type Disconnect Header

type Packet struct {
	Ack         *Ack
	Header      *Header
	Connect     *Connect
	Connack     *Connack
	Suback      *Suback
	Publish     *Publish
	Subscribe   *Subscribe
	Unsubscribe *Unsubscribe
}

// MQTT v3.1.1标准，固定头部中的剩余长度字段最多4字节
const MAX_LEN_BYTES = 4

// 编码剩余长度字段，包含可变头部和有效载荷（如果存在）
// 不包含存储自身所需的字节数。参考MQTT v3.1.1算法实现
func EncodeLength(buf []byte, length int) int {
	bytes := 0
	for {
		if bytes+1 > MAX_LEN_BYTES {
			return bytes
		}
		d := length % 128
		length /= 128
		// 如果还有更多数字需要编码，设置当前数字的最高位
		if length > 0 {
			d |= 128
		}
		buf[bytes] = byte(d)
		bytes++
		if length <= 0 {
			break
		}
	}
	return bytes
}

// 解码剩余长度字段，包含可变头部和有效载荷（如果存在）
// 不包含存储长度所需的字节。参考MQTT v3.1.1算法实现
// TODO 处理multiplier > 128*128*128的情况
func DecodeLength(buf *[]byte) uint64 {
	var c byte
	multiplier := 1
	value := uint64(0)
	for {
		c = (*buf)[0]
		value += uint64(c&127) * uint64(multiplier)
		multiplier *= 128
		*buf = (*buf)[1:]
		if (c & 128) == 0 {
			break
		}
	}
	return value
}

// MQTT解包函数
func UnpackMqttConnect(data []byte, header *Header, packet *Packet) int {
	buf := data
	if packet.Connect == nil {
		packet.Connect = &Connect{}
	}
	// set header on packet
	packet.Connect.Header = *header
	// 解码剩余长度
	length := DecodeLength(&buf)
	init := buf
	// 跳过协议名和保留位检查，直接到第8字节
	buf = init[8:]
	// 读取可变头部标志字节
	packet.Connect.Flags.Byte = buf[0]
	// 解析标志位
	fb := packet.Connect.Flags.Byte
	packet.Connect.Flags.Bits.Reserved = (fb & 0x01) != 0
	packet.Connect.Flags.Bits.CleanSession = (fb & 0x02) != 0
	packet.Connect.Flags.Bits.Will = (fb & 0x04) != 0
	packet.Connect.Flags.Bits.WillQoS = QoSLevel((fb & 0x18) >> 3)
	packet.Connect.Flags.Bits.WillRetain = (fb & 0x20) != 0
	packet.Connect.Flags.Bits.Password = (fb & 0x40) != 0
	packet.Connect.Flags.Bits.Username = (fb & 0x80) != 0
	buf = buf[1:]
	// 读取keepalive（2字节）
	packet.Connect.Payload.Keepalive = uint16(buf[0])<<8 | uint16(buf[1])
	buf = buf[2:]
	// 读取客户端ID长度（2字节）
	cidLen := uint16(buf[0])<<8 | uint16(buf[1])
	buf = buf[2:]
	// 读取客户端ID
	if cidLen > 0 {
		packet.Connect.Payload.ClientID = make([]byte, cidLen)
		copy(packet.Connect.Payload.ClientID, buf[:cidLen])
		buf = buf[cidLen:]
	}
	// 如果设置了will标志，读取will主题和消息
	if packet.Connect.Flags.Bits.Will {
		topicLen := uint16(buf[0])<<8 | uint16(buf[1])
		buf = buf[2:]
		packet.Connect.Payload.WillTopic = make([]byte, topicLen)
		copy(packet.Connect.Payload.WillTopic, buf[:topicLen])
		buf = buf[topicLen:]

		msgLen := uint16(buf[0])<<8 | uint16(buf[1])
		buf = buf[2:]
		packet.Connect.Payload.WillMessage = make([]byte, msgLen)
		copy(packet.Connect.Payload.WillMessage, buf[:msgLen])
		buf = buf[msgLen:]
	}
	// 如果设置了username标志，读取用户名
	if packet.Connect.Flags.Bits.Username {
		userLen := uint16(buf[0])<<8 | uint16(buf[1])
		buf = buf[2:]
		packet.Connect.Payload.Username = make([]byte, userLen)
		copy(packet.Connect.Payload.Username, buf[:userLen])
		buf = buf[userLen:]
	}
	// 如果设置了password标志，读取密码
	if packet.Connect.Flags.Bits.Password {
		passLen := uint16(buf[0])<<8 | uint16(buf[1])
		buf = buf[2:]
		packet.Connect.Payload.Password = make([]byte, passLen)
		copy(packet.Connect.Payload.Password, buf[:passLen])
		buf = buf[passLen:]
	}
	return int(length)
}

func UnpackMqttPublish(data []byte, header *Header, packet *Packet) int {
	buf := data
	// 解码剩余长度
	length := DecodeLength(&buf)
	// propagate header into publish
	if packet.Publish == nil {
		packet.Publish = &Publish{}
	}
	packet.Publish.Header = *header
	// 读取主题长度和主题
	topicLen := uint16(buf[0])<<8 | uint16(buf[1])
	buf = buf[2:]
	packet.Publish.Topic = make([]byte, topicLen)
	copy(packet.Publish.Topic, buf[:topicLen])
	buf = buf[topicLen:]
	packet.Publish.TopicLen = topicLen

	messageLen := length
	// 读取报文ID（如果QoS > AT_MOST_ONCE）
	if header.Bits.QoS > AT_MOST_ONCE {
		packet.Publish.PktID = uint16(buf[0])<<8 | uint16(buf[1])
		buf = buf[2:]
		messageLen -= 2
	}
	// 计算消息长度
	messageLen -= (2 + uint64(topicLen))
	packet.Publish.Payload = make([]byte, messageLen)
	copy(packet.Publish.Payload, buf[:messageLen])
	packet.Publish.PayloadLen = uint16(messageLen)
	return int(length)
}

func UnpackMqttSubscribe(data []byte, header *Header, packet *Packet) int {
	buf := data
	if packet.Subscribe == nil {
		packet.Subscribe = &Subscribe{}
	}
	packet.Subscribe.Header = *header
	// 解码剩余长度
	length := DecodeLength(&buf)
	remainingBytes := length
	// 读取报文ID
	packet.Subscribe.PktID = uint16(buf[0])<<8 | uint16(buf[1])
	buf = buf[2:]
	remainingBytes -= 2

	i := 0
	var tuples []struct {
		TopicLen uint16
		Topic    []byte
		QoS      uint
	}
	// 循环读取所有主题过滤器元组
	for remainingBytes > 0 {
		// 读取主题长度
		topicLen := uint16(buf[0])<<8 | uint16(buf[1])
		buf = buf[2:]
		remainingBytes -= 2

		// 读取主题
		topic := make([]byte, topicLen)
		copy(topic, buf[:topicLen])
		buf = buf[topicLen:]
		remainingBytes -= uint64(topicLen)

		// 读取QoS
		qos := uint(buf[0])
		buf = buf[1:]
		remainingBytes -= 1

		// 添加到元组切片
		tuples = append(tuples, struct {
			TopicLen uint16
			Topic    []byte
			QoS      uint
		}{
			TopicLen: topicLen,
			Topic:    topic,
			QoS:      qos,
		})
		i++
	}
	packet.Subscribe.Tuples = tuples
	packet.Subscribe.TuplesLen = uint16(i)
	return int(length)
}

func UnpackMqttUnsubscribe(data []byte, header *Header, packet *Packet) int {
	buf := data
	if packet.Unsubscribe == nil {
		packet.Unsubscribe = &Unsubscribe{}
	}
	packet.Unsubscribe.Header = *header
	// 解码剩余长度
	length := DecodeLength(&buf)
	remainingBytes := length
	// 读取报文ID
	packet.Unsubscribe.PktID = uint16(buf[0])<<8 | uint16(buf[1])
	buf = buf[2:]
	remainingBytes -= 2

	i := 0
	var tuples []struct {
		TopicLen uint16
		Topic    []byte
	}
	// 循环读取所有主题过滤器元组
	for remainingBytes > 0 {
		// 读取主题长度
		topicLen := uint16(buf[0])<<8 | uint16(buf[1])
		buf = buf[2:]
		remainingBytes -= 2

		// 读取主题
		topic := make([]byte, topicLen)
		copy(topic, buf[:topicLen])
		buf = buf[topicLen:]
		remainingBytes -= uint64(topicLen)

		// 添加到元组切片
		tuples = append(tuples, struct {
			TopicLen uint16
			Topic    []byte
		}{
			TopicLen: topicLen,
			Topic:    topic,
		})
		i++
	}
	packet.Unsubscribe.Tuples = tuples
	packet.Unsubscribe.TuplesLen = uint16(i)
	return int(length)
}

func UnpackMqttAck(data []byte, header *Header, packet *Packet) int {
	buf := data
	if packet.Ack == nil {
		packet.Ack = &Ack{}
	}
	packet.Ack.Header = *header
	// 解码剩余长度
	length := DecodeLength(&buf)
	// 读取报文ID
	packet.Ack.PktID = uint16(buf[0])<<8 | uint16(buf[1])
	return int(length)
}

// 解包处理器映射
var unpackHandlers = [11]func([]byte, *Header, *Packet) int{
	nil,
	UnpackMqttConnect,
	nil,
	UnpackMqttPublish,
	UnpackMqttAck,
	UnpackMqttAck,
	UnpackMqttAck,
	UnpackMqttAck,
	UnpackMqttSubscribe,
	nil,
	UnpackMqttUnsubscribe,
}

func UnpackPacket(data []byte, packet *Packet) int {
	// 读取固定头部第一个字节
	typeByte := data[0]
	header := &Header{Byte: typeByte}

	// 设置头部位字段
	header.Bits.Type = PacketType((typeByte & 0xF0) >> 4)
	header.Bits.Dup = (typeByte & 0x08) != 0
	header.Bits.QoS = QoSLevel((typeByte & 0x06) >> 1)
	header.Bits.Retain = (typeByte & 0x01) != 0

	// 处理特殊报文类型
	if header.Bits.Type == DISCONNECT ||
		header.Bits.Type == PINGREQ ||
		header.Bits.Type == PINGRESP {
		packet.Header = header
		return 0
	}

	// 根据报文类型调用相应的解包处理器
	if int(header.Bits.Type) < len(unpackHandlers) && unpackHandlers[header.Bits.Type] != nil {
		return unpackHandlers[header.Bits.Type](data[1:], header, packet)
	}

	return -1 // 不支持的报文类型
}

// MQTT报文打包函数
var packHandlers = [13]func(*Packet) []byte{
	nil,
	nil,
	PackMqttConnack,
	PackMqttPublish,
	PackMqttAck,
	PackMqttAck,
	PackMqttAck,
	PackMqttAck,
	nil,
	PackMqttSuback,
	nil,
	PackMqttAck,
	nil,
}

func PackMqttPacket(packet *Packet, ptype PacketType) []byte {
	if ptype == PINGREQ || ptype == PINGRESP {
		return PackMqttHeader(packet.Header)
	}
	return packHandlers[ptype](packet)
}

func PackMqttHeader(header *Header) []byte {
	packed := make([]byte, MQTT_HEADER_LEN)
	packed[0] = header.Byte
	EncodeLength(packed[1:], 0)
	return packed
}

func PackMqttAck(packet *Packet) []byte {
	// Fixed header(1) + remaining length(1) + packet id(2) = 4 bytes
	packed := make([]byte, 4)
	packed[0] = packet.Ack.Header.Byte
	// remaining length is always 2 for ACK pkts with only Packet Identifier
	EncodeLength(packed[1:], 2)
	// Packet Identifier
	packed[2] = byte(packet.Ack.PktID >> 8)
	packed[3] = byte(packet.Ack.PktID)
	return packed
}

func PackMqttConnack(packet *Packet) []byte {
	// Fixed header(1) + remaining length(1) + flags(1) + return code(1) = 4
	packed := make([]byte, 4)
	packed[0] = packet.Connack.Header.Byte
	// remaining length is 2 bytes for CONNACK variable header
	EncodeLength(packed[1:], 2)
	packed[2] = packet.Connack.Flags.Byte
	packed[3] = packet.Connack.Rc
	return packed
}

func PackMqttSuback(packet *Packet) []byte {
	lenField := make([]byte, MAX_LEN_BYTES)
	lenSize := EncodeLength(lenField, int(2+packet.Suback.RcsLen))
	pktlen := 1 + lenSize + 2 + int(packet.Suback.RcsLen)
	packed := make([]byte, pktlen)
	ptr := packed

	ptr[0] = packet.Suback.Header.Byte
	ptr = ptr[1:]
	copy(ptr, lenField[:lenSize])
	ptr = ptr[lenSize:]
	ptr[0] = byte(packet.Suback.PktID >> 8)
	ptr[1] = byte(packet.Suback.PktID)
	ptr = ptr[2:]
	for i := 0; i < int(packet.Suback.RcsLen); i++ {
		ptr[i] = packet.Suback.Rcs[i]
	}
	return packed
}

func PackMqttPublish(packet *Packet) []byte {
	var baseLen int
	if packet.Publish.Header.Bits.QoS > AT_MOST_ONCE {
		baseLen = 2 + 2 + int(packet.Publish.TopicLen) + 2 + int(packet.Publish.PayloadLen)
	} else {
		baseLen = 2 + int(packet.Publish.TopicLen) + int(packet.Publish.PayloadLen)
	}

	lenField := make([]byte, MAX_LEN_BYTES)
	lenSize := EncodeLength(lenField, baseLen)
	totalLen := 1 + lenSize + baseLen

	packed := make([]byte, totalLen)
	ptr := packed

	ptr[0] = packet.Publish.Header.Byte
	ptr = ptr[1:]
	copy(ptr, lenField[:lenSize])
	ptr = ptr[lenSize:]

	ptr[0] = byte(packet.Publish.TopicLen >> 8)
	ptr[1] = byte(packet.Publish.TopicLen)
	ptr = ptr[2:]
	copy(ptr, packet.Publish.Topic)
	ptr = ptr[packet.Publish.TopicLen:]

	if packet.Publish.Header.Bits.QoS > AT_MOST_ONCE {
		ptr[0] = byte(packet.Publish.PktID >> 8)
		ptr[1] = byte(packet.Publish.PktID)
		ptr = ptr[2:]
	}

	copy(ptr, packet.Publish.Payload)
	return packed
}
