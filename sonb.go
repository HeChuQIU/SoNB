package main

import (
	"fmt"
	"net"

	"github.com/spf13/viper"
	"SoNB/internal/mqtt"
)

type Config struct {
	ListenAddress string `mapstructure:"listen_address"`
	MaxRequestSize int    `mapstructure:"max_request_size"`
}

var config *Config

func MustConfig() {
	viper.SetConfigFile("./configs/config.toml")
	err := viper.ReadInConfig()
	if err != nil {
		panic(err)
	}
	config = &Config{}
	if err := viper.Unmarshal(config); err != nil {
		panic(fmt.Errorf("unable to unmarshal config: %w", err))
	}
}

func Process(conn net.Conn, broker *mqtt.Broker, cfg *Config) {
	defer conn.Close()
	srv := mqtt.NewServer(conn, mqtt.Config{MaxRequestSize: cfg.MaxRequestSize})
	srv.SetBroker(broker)
	for {
		if err := srv.ReceivePacket(); err != nil {
			fmt.Println("client closed or error:", err)
			return
		}
	}
}

func MustStartServer(address string) (listener net.Listener) {
	listener, err := net.Listen("tcp", address)
	if err != nil {
		panic(err)
	}
	return listener
}

func main() {
	MustConfig()
	listener := MustStartServer(config.ListenAddress)
	broker := mqtt.NewBroker()
	for {
		conn, err := listener.Accept()
		if err != nil {
			fmt.Println("accept failed, err:", err)
			continue
		}
		// Pass shared broker by attaching to server via wrapper
		go Process(conn, broker, config)
	}
}
