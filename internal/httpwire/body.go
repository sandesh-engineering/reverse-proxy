package httpwire

import (
	"bufio"
	"fmt"
	"io"
	"strconv"
	"strings"
)

// ForwardResponseBody reports mustClose = true when the body had no length:
// its end was marked only by upstream closing, so the client connection must close too.
func ForwardResponseBody(upstreamReader *bufio.Reader, clientWriter *bufio.Writer, resp *ResponseHead, requestMethod string) (mustClose bool, err error) {
	// Send the head now so the client isn't kept waiting while the body is on its way.
	if err := clientWriter.Flush(); err != nil {
		return true, err
	}

	if responseHasNoBody(requestMethod, resp.StatusCode) {
		return false, nil
	}

	if strings.EqualFold(resp.Headers["transfer-encoding"], "chunked") {
		return false, forwardChunkedBody(upstreamReader, clientWriter)
	}

	if contentLength := resp.Headers["content-length"]; contentLength != "" {
		bodySize, err := strconv.ParseInt(contentLength, 10, 64)
		if err != nil || bodySize < 0 {
			return true, fmt.Errorf("invalid response content-length")
		}

		if _, err := io.CopyN(clientWriter, upstreamReader, bodySize); err != nil {
			return true, err
		}

		return false, clientWriter.Flush()
	}

	// No framing: the body ends when upstream closes.
	if _, err := io.Copy(clientWriter, upstreamReader); err != nil {
		return true, err
	}

	return true, clientWriter.Flush()
}

func forwardChunkedBody(upstreamReader *bufio.Reader, clientWriter *bufio.Writer) error {
	for {
		sizeLine, err := upstreamReader.ReadString('\n')
		if err != nil {
			return err
		}

		if _, err := clientWriter.WriteString(sizeLine); err != nil {
			return err
		}

		chunkSize, err := parseChunkSize(sizeLine)
		if err != nil {
			return err
		}

		if chunkSize == 0 {
			if err := forwardTrailers(upstreamReader, clientWriter); err != nil {
				return err
			}
			return clientWriter.Flush()
		}

		if err := forwardChunkData(upstreamReader, clientWriter, chunkSize); err != nil {
			return err
		}

		// Flush each chunk instead of waiting for the buffer to fill.
		if err := clientWriter.Flush(); err != nil {
			return err
		}
	}
}

// parseChunkSize ignores chunk extensions after ';'.
func parseChunkSize(sizeLine string) (int64, error) {
	sizeText := strings.TrimSpace(sizeLine)
	sizeText = strings.SplitN(sizeText, ";", 2)[0]

	return strconv.ParseInt(sizeText, 16, 64)
}

func forwardChunkData(upstreamReader *bufio.Reader, clientWriter *bufio.Writer, chunkSize int64) error {
	if _, err := io.CopyN(clientWriter, upstreamReader, chunkSize); err != nil {
		return err
	}

	crlf := make([]byte, 2)

	if _, err := io.ReadFull(upstreamReader, crlf); err != nil {
		return err
	}

	if string(crlf) != "\r\n" {
		return fmt.Errorf("invalid chunk delimiter")
	}

	_, err := clientWriter.Write(crlf)
	return err
}

func forwardTrailers(upstreamReader *bufio.Reader, clientWriter *bufio.Writer) error {
	for {
		trailer, err := upstreamReader.ReadString('\n')
		if err != nil {
			return err
		}

		if _, err := clientWriter.WriteString(trailer); err != nil {
			return err
		}

		if trailer == "\r\n" {
			return nil
		}
	}
}
