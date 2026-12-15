package httpwire

import (
	"bufio"
	"fmt"
	"io"
	"strconv"
	"strings"
)

type Request struct {
	Method   string
	Path     string
	Protocol string
	Headers  map[string]string
	Body     []byte
}

func ReadRequest(reader *bufio.Reader) (*Request, error) {
	line, err := reader.ReadString('\n')
	if err != nil {
		return nil, err
	}

	parts := strings.Fields(line)
	if len(parts) != 3 {
		return nil, fmt.Errorf("invalid request line: %s", line)
	}

	headers, err := readHeaders(reader)
	if err != nil {
		return nil, err
	}

	body, err := readContentLengthBody(reader, headers)
	if err != nil {
		return nil, err
	}

	return &Request{
		Method:   parts[0],
		Path:     parts[1],
		Protocol: parts[2],
		Headers:  headers,
		Body:     body,
	}, nil
}

func readContentLengthBody(reader *bufio.Reader, headers map[string]string) ([]byte, error) {
	contentLength := headers["content-length"]
	if contentLength == "" {
		return nil, nil
	}

	bodySize, err := strconv.Atoi(contentLength)
	if err != nil || bodySize < 0 {
		return nil, fmt.Errorf("invalid content-length")
	}

	body := make([]byte, bodySize)
	if _, err := io.ReadFull(reader, body); err != nil {
		return nil, err
	}

	return body, nil
}

func WriteRequest(writer *bufio.Writer, req *Request) error {
	if _, err := fmt.Fprintf(writer, "%s %s %s\r\n", req.Method, req.Path, req.Protocol); err != nil {
		return err
	}

	if err := writeHeaders(writer, req.Headers); err != nil {
		return err
	}

	if _, err := writer.Write(req.Body); err != nil {
		return err
	}

	return writer.Flush()
}
