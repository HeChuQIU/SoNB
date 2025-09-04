package mqtt

import (
	"encoding/binary"
)

func unpackU8(buf *[]byte) uint8 {
	val := (*buf)[0]
	*buf = (*buf)[1:]
	return val
}

func unpackU16(buf *[]byte) uint16 {
	val := binary.BigEndian.Uint16(*buf)
	*buf = (*buf)[2:]
	return val
}

func unpackU32(buf *[]byte) uint32 {
	val := binary.BigEndian.Uint32(*buf)
	*buf = (*buf)[4:]
	return val
}

func unpackBytes(buf *[]byte, length int) []byte {
	str := make([]byte, length)
	copy(str, (*buf)[:length])
	*buf = (*buf)[length:]
	return str
}

func unpackString16(buf *[]byte) ([]byte, uint16) {
	length := unpackU16(buf)
	str := unpackBytes(buf, int(length))
	return str, length
}

func packU8(buf *[]byte, val uint8) {
	*buf = append(*buf, val)
}

func packU16(buf *[]byte, val uint16) {
	bytes := make([]byte, 2)
	binary.BigEndian.PutUint16(bytes, val)
	*buf = append(*buf, bytes...)
}

func packU32(buf *[]byte, val uint32) {
	bytes := make([]byte, 4)
	binary.BigEndian.PutUint32(bytes, val)
	*buf = append(*buf, bytes...)
}

func packBytes(buf *[]byte, data []byte) {
	*buf = append(*buf, data...)
}
