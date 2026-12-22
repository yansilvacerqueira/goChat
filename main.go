package main

import (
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
	chanMessages := make(chan Message)
	go subscribeToChan(chanMessages)

	for {
		conn, err := listener.Accept()
		if err != nil {
			log.Print("WARNING: Connection not Accepted!!!")
		}

		chanMessages <- Message{
			conn:    conn,
			content: "",
			typeM:   NewConn,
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
	content := make([]byte, 512)

	for {
		n, err := conn.Read(content)
		if err != nil {
			log.Print("WARNING: Not was possible read the content from this connection.")
			conn.Close()
		}

		mess := Message{
			conn:    conn,
			content: string(content[:n]),
			typeM:   NewMessage,
		}

		chanM <- mess
	}
}
