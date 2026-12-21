package main

import (
	"fmt"
	"log"
	"net"
)

const TCPPort = "6979"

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
		getMessageFromConn(conn)
	}
}

func getMessageFromConn(conn net.Conn) {
	content := make([]byte, 512)

	n, err := conn.Read(content)
	if err != nil {
		log.Print("WARNING: Not was possible read the content from this connection.")
		conn.Close()
	}

	fmt.Print(n)
}
