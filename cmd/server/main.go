package main

import (
	"bufio"
	"io"
	"log"
	"log/slog"
	"net"
	"strconv"
	"strings"
)

func main() {
	listener, err := net.Listen("tcp", ":5050")
	if err != nil {
		log.Fatal("Error listening:", err)
	}
	defer listener.Close()

	for {
		conn, err := listener.Accept()
		if err != nil {
			log.Println("Error accepting connection:", conn)
			continue
		}

	}
}

func handleConnection(conn net.Conn) error {
	reader := bufio.NewReader(conn)
	headers := make(map[string]string)

	// Since the request is just a raw byte stream so we need to extract high level things manually
	// Read for the method, http, path
	request, err := reader.ReadString('\n')
	slog.Info("Request first line", request)
	if err != nil {
		slog.Error("Error while reading request", err)
		return err
	}

	// Extract since this is in part method, path, protocol
	parts := strings.Fields(request)
	slog.Info("Request first line parts", parts)

	// Reading the headers
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			slog.Error("Error while reading headers", err)
			return err
		}

		if line == "\r\n" {
			break
		}

		// No split since the value itself might contain ':' for which we don't want to split
		val := strings.SplitN(line, ":", 2)
		if len(val) != 2 {
			slog.Error("Error while parsing headers")
			return nil
		}

		headers[strings.ToLower(strings.TrimSpace(val[0]))] = strings.TrimSpace(val[1])
	}
	slog.Info("Request headers from proxy", headers)

	// Getting the length of the content that the client is sending
	bodySize, bodyconverr := strconv.Atoi(headers["content-length"])
	if bodyconverr != nil {
		return bodyconverr
	}

	body := make([]byte, bodySize)

	// Reading the request body
	_, bodyerr := io.ReadFull(reader, body)
	if bodyerr != nil {
		return bodyerr
	}
	slog.Info("Request body from proxy", body)

	response := "Response for the request"
	_, error := conn.Write([]byte(response))
	if error != nil {
		log.Println("Error sending response:", conn)
	}

	return nil
}
