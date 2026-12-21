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

	for {
		conn, err := listener.Accept()
		if err != nil {
			log.Print("WARNING: Connection not Accepted!!!")
		}

		chanMessages := make(chan Message)

		go getMessageFromConn(conn, chanMessages)
		go getMessageFromChan(chanMessages)
	}
}

func getMessageFromChan(chanM chan Message) {
	for {
		message := <-chanM
		log.Print(message.typeM)
	}
}

func getMessageFromConn(conn net.Conn, chanM chan Message) {
	for {
		content := make([]byte, 512)

		_, err := conn.Read(content)
		if err != nil {
			log.Print("WARNING: Not was possible read the content from this connection.")
			conn.Close()
		}

		mess := Message{
			conn:    conn,
			content: string(content),
			typeM:   NewMessage,
		}

		chanM <- mess
	}
}
