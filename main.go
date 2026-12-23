package main

import (
	"errors"
	"io"
	"log"
	"net"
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
		log.Panicf("ERROR: Not was possible to create the listener at Port => %s", TCPPort)
	}

	defer func() {
		if err := listener.Close(); err != nil {
			log.Panicf("ERROR: Close Listener => %s", err)
		}
	}()

	chanMessages := make(chan Message)
	go subscribeToChan(chanMessages)

	for {
		conn, err := listener.Accept()
		if err != nil {
			log.Print("WARNING: Connection not Accepted!!!")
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
		case CloseConn:
			if _, ok := connections[key]; !ok {
				continue
			}

			delete(connections, key)

			if err := message.conn.Close(); err != nil {
				log.Printf("close %s: %v", key, err)
			}
		case NewMessage:
			for _, v := range connections {

				sameConn := connections[key] == v
				if sameConn {
					continue
				}

				_, err := v.Write([]byte(message.content))
				if err != nil {
					log.Print("WARNING: Not was possible write the message")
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
				log.Printf("WARNING: read problem %s: %v", conn.RemoteAddr(), err)
			}
			return
		}
	}
}
