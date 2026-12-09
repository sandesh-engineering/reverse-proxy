package main

import (
	"bufio"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"time"
)

func main() {
	listener, err := net.Listen("tcp", ":50")
	if err != nil {
		log.Fatal("Error listening:", err)
	}
	defer listener.Close()

	for {
		// Accepting the connections
		conn, err := listener.Accept()
		if err != nil {
			log.Println("Error accepting connection:", conn)
			continue
		}

		// New go routine so that we don't block the clients who want to connect with ones whose request are being forwarded
		go handleConnection(conn)
	}
}

// Takes the things that are provided from clients (req body, headers) to the actual server
func handleConnection(conn net.Conn) error {
	defer conn.Close()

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

	var method, path, protocol = parts[0], parts[1], parts[2]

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
	slog.Info("Request headers", headers)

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
	slog.Info("Request body", body)

	// Forward the request to the actual server
	connection, err := net.DialTimeout("tcp", "localhost:5050", 5*time.Second)
	if err != nil {
		slog.Error("Error from server", err)
		return err
	}

	// Forwarding all of the things that have been received till now
	writer := bufio.NewWriter(connection)
	_, reqlineerr := fmt.Fprintf(writer, "%s %s %s\r\n", method, path, protocol)
	if reqlineerr != nil {
		return reqlineerr
	}
	for key, val := range headers {
		_, err := writer.WriteString(fmt.Sprintf("%s: %s\r\n", key, val))
		if err != nil {
			return err
		}
	}
	writer.WriteString("\r\n")
	writer.Write(body)
	flusherr := writer.Flush()
	if flusherr != nil {
		return flusherr
	}

	response, readerr := bufio.NewReader(connection).ReadString('\n')
	if err != nil {
		slog.Error("Failed to read response", readerr)
		return readerr
	}

	slog.Info("Response from server", response)

	conn.Write([]byte(response))

	return nil
}
