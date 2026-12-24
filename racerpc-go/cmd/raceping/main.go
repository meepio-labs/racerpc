// raceping checks a native RACE endpoint with one protocol round trip.
package main

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"time"

	"github.com/meepio-labs/racerpc/racerpc-go/frame"
)

func probe(addr string, timeout time.Duration) (time.Duration, error) {
	var token [8]byte
	if _, err := rand.Read(token[:]); err != nil {
		return 0, err
	}
	id := int64(binary.BigEndian.Uint64(token[:]))
	deadline := time.Now().Add(timeout)
	dialer := net.Dialer{Deadline: deadline}
	conn, err := dialer.Dial("tcp", addr)
	if err != nil {
		return 0, err
	}
	defer conn.Close()
	if err := conn.SetDeadline(deadline); err != nil {
		return 0, err
	}
	ping, err := frame.Encode(frame.Heartbeat(frame.FrameHeartbeatPing, id))
	if err != nil {
		return 0, err
	}
	want, err := frame.Encode(frame.Heartbeat(frame.FrameHeartbeatPong, id))
	if err != nil {
		return 0, err
	}
	start := time.Now()
	if _, err := conn.Write(ping); err != nil {
		return 0, err
	}
	var reply [frame.HeaderLength]byte
	if _, err := io.ReadFull(conn, reply[:]); err != nil {
		return 0, err
	}
	if !bytes.Equal(reply[:], want) {
		return 0, errors.New("expected empty RACE v1 PONG matching this probe")
	}
	return time.Since(start), nil
}

func main() {
	timeout := flag.Duration("timeout", 5*time.Second, "total budget for TCP connect and RACE PING/PONG")
	flag.Parse()
	if flag.NArg() != 1 || *timeout <= 0 {
		fmt.Fprintln(os.Stderr, "usage: raceping [-timeout 5s] host:port")
		os.Exit(2)
	}
	rtt, err := probe(flag.Arg(0), *timeout)
	if err != nil {
		fmt.Fprintln(os.Stderr, "RACE probe failed:", err)
		os.Exit(1)
	}
	fmt.Printf("PONG %s rtt=%s\n", flag.Arg(0), rtt)
}
