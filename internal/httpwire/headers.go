// Package httpwire reads and writes the HTTP/1.1 wire format. It knows nothing about networking.
package httpwire

import (
	"bufio"
	"fmt"
	"strings"
)

// Transfer-Encoding is left out on purpose: chunked bodies are forwarded unchanged.
var hopByHopHeaders = []string{
	"connection",
	"keep-alive",
	"proxy-connection",
	"upgrade",
	"te",
	"trailer",
	"proxy-authorization",
	"proxy-authenticate",
}

func RemoveHopByHopHeaders(headers map[string]string) {
	for _, name := range hopByHopHeaders {
		delete(headers, name)
	}
}

// WantsClose must be checked before RemoveHopByHopHeaders, which deletes the Connection header.
func WantsClose(headers map[string]string) bool {
	return strings.EqualFold(headers["connection"], "close")
}

// readHeaders lowercases header names.
func readHeaders(reader *bufio.Reader) (map[string]string, error) {
	headers := make(map[string]string)

	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			return nil, err
		}

		if line == "\r\n" {
			return headers, nil
		}

		val := strings.SplitN(line, ":", 2)
		if len(val) != 2 {
			return nil, fmt.Errorf("malformed header: %s", line)
		}

		headers[strings.ToLower(strings.TrimSpace(val[0]))] = strings.TrimSpace(val[1])
	}
}

func writeHeaders(writer *bufio.Writer, headers map[string]string) error {
	for key, val := range headers {
		if _, err := fmt.Fprintf(writer, "%s: %s\r\n", key, val); err != nil {
			return err
		}
	}

	_, err := writer.WriteString("\r\n")
	return err
}
