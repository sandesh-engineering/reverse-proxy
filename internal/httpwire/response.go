package httpwire

import (
	"bufio"
	"fmt"
	"strconv"
	"strings"
)

// ResponseHead has no body field: the body is streamed straight to the client.
type ResponseHead struct {
	StatusLine string
	StatusCode int
	Headers    map[string]string
}

// ReadResponseHead leaves the body unread in the reader.
func ReadResponseHead(reader *bufio.Reader) (*ResponseHead, error) {
	statusLine, err := reader.ReadString('\n')
	if err != nil {
		return nil, err
	}

	statusCode, err := parseStatusCode(statusLine)
	if err != nil {
		return nil, err
	}

	headers, err := readHeaders(reader)
	if err != nil {
		return nil, err
	}

	return &ResponseHead{StatusLine: statusLine, StatusCode: statusCode, Headers: headers}, nil
}

func parseStatusCode(statusLine string) (int, error) {
	parts := strings.Fields(statusLine)
	if len(parts) < 2 {
		return 0, fmt.Errorf("invalid status line: %s", statusLine)
	}

	code, err := strconv.Atoi(parts[1])
	if err != nil {
		return 0, fmt.Errorf("invalid status code: %s", parts[1])
	}

	return code, nil
}

// WriteResponseHead does not flush: ForwardResponseBody does.
func WriteResponseHead(writer *bufio.Writer, resp *ResponseHead) error {
	if _, err := writer.WriteString(resp.StatusLine); err != nil {
		return err
	}

	return writeHeaders(writer, resp.Headers)
}

func responseHasNoBody(requestMethod string, statusCode int) bool {
	if requestMethod == "HEAD" {
		return true
	}

	isInformational := statusCode >= 100 && statusCode < 200

	return isInformational || statusCode == 204 || statusCode == 304
}
