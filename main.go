package main

import (
	"errors"
	"io"
	"log/slog"
	"net"
	"os"
)

const TCPPort = "6979"

type Message struct {
	conn    net.Conn
	content string
	typeM   int
}

const (
	NewMessage = iota
	NewConn
	CloseConn
)

func main() {
	listener, err := net.Listen("tcp", ":"+TCPPort)
	if err != nil {
		slog.Error("failed to start listener", "port", TCPPort, "err", err)
		os.Exit(1)
	}

	defer func() {
		if err := listener.Close(); err != nil {
			slog.Error("failed to close listener", "err", err)
		}
	}()

	slog.Info("server listening", "addr", listener.Addr().String())

	chanMessages := make(chan Message)
	go subscribeToChan(chanMessages)

	for {
		conn, err := listener.Accept()
		if err != nil {
			slog.Warn("failed to accept connection", "err", err)
			continue
		}

		chanMessages <- Message{
			conn:  conn,
			typeM: NewConn,
		}

		go getMessageFromConn(conn, chanMessages)
	}
}

func subscribeToChan(chanM chan Message) {
	connections := make(map[string]net.Conn)

	for {
		message := <-chanM
		key := message.conn.RemoteAddr().String()

		switch message.typeM {
		case NewConn:
			connections[key] = message.conn
			slog.Info("client connected", "client", key, "total", len(connections))

		case CloseConn:
			if _, ok := connections[key]; !ok {
				continue
			}

			delete(connections, key)

			if err := message.conn.Close(); err != nil {
				slog.Warn("failed to close connection", "client", key, "err", err)
			}
			slog.Info("client disconnected", "client", key, "total", len(connections))

		case NewMessage:
			for k, v := range connections {
				if k == key {
					continue
				}

				if _, err := v.Write([]byte(message.content)); err != nil {
					slog.Warn("failed to write message", "client", k, "sender", key, "err", err)
				}
			}
		}
	}
}

func getMessageFromConn(conn net.Conn, chanM chan Message) {
	defer func() {
		chanM <- Message{
			conn:  conn,
			typeM: CloseConn,
		}
	}()

	content := make([]byte, 512)

	for {
		n, err := conn.Read(content)
		hasContent := n > 0

		if hasContent {
			mess := Message{
				conn:    conn,
				content: string(content[:n]),
				typeM:   NewMessage,
			}
			chanM <- mess
		}

		if err != nil {
			if !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
				slog.Warn("failed to read from client", "client", conn.RemoteAddr().String(), "err", err)
			}
			return
		}
	}
}
