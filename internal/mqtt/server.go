package mqtt

import (
	"bufio"
	"errors"
	"io"
)

type Server struct {
	config Config
	reader *bufio.Reader
	writer *bufio.Writer
}

func NewServer(rw io.ReadWriter, config Config) *Server {
	return &Server{
		config: config,
		reader: bufio.NewReaderSize(rw, config.maxRequestSize),
		writer: bufio.NewWriterSize(rw, config.maxRequestSize),
	}
}

func (s *Server) Connect() error {

}

func (s *Server) Close() {
}

func (s *Server) ReceivePacket() (err error) {
	packetTypeByte, err := s.reader.ReadByte()
	if err != nil {
		return err
	}
	switch packetTypeByte {
	case CONNACK_BYTE:
		break
	case PUBLISH_BYTE:
		break
	case PUBACK_BYTE:
		break
	case PUBREC_BYTE:
		break
	case PUBREL_BYTE:
		break
	case PUBCOMP_BYTE:
		break
	case SUBACK_BYTE:
		break
	case UNSUBACK_BYTE:
		break
	case PINGRESP_BYTE:
		break
	default:
		return errors.New("未知包类型")
	}
}
