package main

import (
	"bufio"
	"fmt"
	"io"
	"log"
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

func handleConnection(conn net.Conn) error {
	defer conn.Close()

	reader := bufio.NewReader(conn)
	headers := make(map[string]string)

	// Read request line
	request, err := reader.ReadString('\n')
	if err != nil {
		return err
	}

	parts := strings.Fields(request)
	if len(parts) != 3 {
		return fmt.Errorf("invalid request line: %s", request)
	}

	method, path, protocol := parts[0], parts[1], parts[2]

	// Read request headers
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			return err
		}

		if line == "\r\n" {
			break
		}

		val := strings.SplitN(line, ":", 2)
		if len(val) != 2 {
			return fmt.Errorf("malformed header: %s", line)
		}

		headers[strings.ToLower(strings.TrimSpace(val[0]))] =
			strings.TrimSpace(val[1])
	}

	// Read request body
	var body []byte

	if contentLength := headers["content-length"]; contentLength != "" {
		bodySize, err := strconv.Atoi(contentLength)
		if err != nil || bodySize < 0 {
			return fmt.Errorf("invalid content-length")
		}

		body = make([]byte, bodySize)
		if _, err := io.ReadFull(reader, body); err != nil {
			return err
		}
	}

	// Connect to upstream
	connection, err := net.DialTimeout("tcp", "localhost:5050", 5*time.Second)
	if err != nil {
		return err
	}
	defer connection.Close()

	// Forward request
	writer := bufio.NewWriter(connection)

	if _, err := fmt.Fprintf(writer, "%s %s %s\r\n", method, path, protocol); err != nil {
		return err
	}

	for key, val := range headers {
		if _, err := fmt.Fprintf(writer, "%s: %s\r\n", key, val); err != nil {
			return err
		}
	}

	if _, err := writer.WriteString("\r\n"); err != nil {
		return err
	}

	if _, err := writer.Write(body); err != nil {
		return err
	}

	if err := writer.Flush(); err != nil {
		return err
	}

	// Read upstream response
	upstreamReader := bufio.NewReader(connection)

	statusLine, err := upstreamReader.ReadString('\n')
	if err != nil {
		return err
	}

	responseHeaders := make(map[string]string)

	for {
		line, err := upstreamReader.ReadString('\n')
		if err != nil {
			return err
		}

		if line == "\r\n" {
			break
		}

		val := strings.SplitN(line, ":", 2)
		if len(val) != 2 {
			return fmt.Errorf("malformed response header: %s", line)
		}

		responseHeaders[strings.ToLower(strings.TrimSpace(val[0]))] =
			strings.TrimSpace(val[1])
	}

	// Read upstream response body
	var responseBody []byte

	if contentLength := responseHeaders["content-length"]; contentLength != "" {
		bodySize, err := strconv.Atoi(contentLength)
		if err != nil || bodySize < 0 {
			return fmt.Errorf("invalid response content-length")
		}

		responseBody = make([]byte, bodySize)

		if _, err := io.ReadFull(upstreamReader, responseBody); err != nil {
			return err
		}
	}

	// Forward response to client
	clientWriter := bufio.NewWriter(conn)

	if _, err := clientWriter.WriteString(statusLine); err != nil {
		return err
	}

	for key, val := range responseHeaders {
		if _, err := fmt.Fprintf(clientWriter, "%s: %s\r\n", key, val); err != nil {
			return err
		}
	}

	if _, err := clientWriter.WriteString("\r\n"); err != nil {
		return err
	}

	if _, err := clientWriter.Write(responseBody); err != nil {
		return err
	}

	return clientWriter.Flush()
}
