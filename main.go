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

	conn, err := listener.Accept()
	if err != nil {
		log.Print("WARNING: Connection not Accepted!!!")
	}

	fmt.Println(listener.Addr().String())
	fmt.Println(conn.Close())
}
