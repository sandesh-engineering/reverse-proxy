package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	listenAddr        = ":50"
	upstreamAddr      = "localhost:5050"
	clientReadTimeout = 10 * time.Second // client must send its whole request in this time

	upstreamDialTimeout   = 5 * time.Second  // connecting to upstream
	upstreamHeaderTimeout = 5 * time.Second  // longest wait for each read of the response head
	upstreamIdleTimeout   = 30 * time.Second // longest gap between reads of the response body

	// On Ctrl+C, the longest wait for in-flight connections to finish.
	// Longer than clientReadTimeout, so idle keep-alive clients time out first.
	shutdownTimeout = 15 * time.Second
)

// hopByHopHeaders describe a single connection, so the proxy must not forward them.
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

// deadlineReader resets the connection's read deadline before every Read,
// so a read fails only when no data arrives for timeout. Change timeout
// to switch phases, for example from the header timeout to the idle timeout.
type deadlineReader struct {
	conn    net.Conn
	timeout time.Duration
}

func (r *deadlineReader) Read(p []byte) (int, error) {
	if err := r.conn.SetReadDeadline(time.Now().Add(r.timeout)); err != nil {
		return 0, err
	}

	return r.conn.Read(p)
}

// request is an HTTP request read from the client.
type request struct {
	method   string
	path     string
	protocol string
	headers  map[string]string
	body     []byte
}

// responseHead is the status line and headers of an upstream response.
// The body is not stored here: it is streamed straight to the client.
type responseHead struct {
	statusLine string
	statusCode int
	headers    map[string]string
}

func main() {
	// ctx is cancelled when the process gets Ctrl+C (SIGINT) or SIGTERM.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	listener, err := net.Listen("tcp", listenAddr)
	if err != nil {
		slog.Error("error listening", "addr", listenAddr, "err", err)
		os.Exit(1)
	}

	// On shutdown, close the listener: the blocked Accept below then returns an error.
	go func() {
		<-ctx.Done()
		listener.Close()
	}()

	// wg counts the connections still being handled.
	var wg sync.WaitGroup

	for {
		// Accepting the connections
		conn, err := listener.Accept()
		if err != nil {
			if ctx.Err() != nil {
				break // shutting down: stop accepting
			}
			slog.Error("error accepting connection", "err", err)
			continue
		}

		// New go routine so that we don't block the clients who want to connect with ones whose request are being forwarded
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := handleConnection(ctx, conn); err != nil {
				slog.Error("error handling connection", "client", conn.RemoteAddr().String(), "err", err)
			}
		}()
	}

	shutdown(&wg)
}

// shutdown waits for in-flight connections to finish, at most shutdownTimeout,
// then closes the idle upstream connections in the pool.
func shutdown(wg *sync.WaitGroup) {
	slog.Info("shutting down, waiting for connections to finish")

	// wg.Wait blocks, so run it in a goroutine that closes done when it returns.
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		slog.Info("all connections finished")
	case <-time.After(shutdownTimeout):
		slog.Warn("shutdown timeout reached, closing remaining connections")
	}

	closePool()
}

// handleConnection serves requests from one client connection until the
// client leaves, asks to close, or an error happens (HTTP keep-alive).
// On shutdown it finishes the current request and then stops.
func handleConnection(ctx context.Context, conn net.Conn) error {
	defer conn.Close()

	reader := bufio.NewReader(conn)

	// Keep alive the connection
	for {
		isLast, err := handleSingleRequest(reader, conn)
		if err != nil {
			return err
		}
		if isLast {
			break
		}

		// Shutting down: don't wait for another request on this connection.
		if ctx.Err() != nil {
			break
		}
	}

	return nil
}

// writeGatewayTimeout tells the client that upstream took too long to answer.
// It is only valid before any part of the real response has been sent.
// The write error is ignored: the connection is being closed anyway.
func writeGatewayTimeout(conn net.Conn) {
	_, _ = io.WriteString(conn, "HTTP/1.1 504 Gateway Timeout\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
}

// readRequest reads the request line, headers and body from the client.
func readRequest(reader *bufio.Reader) (*request, error) {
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

	return &request{
		method:   parts[0],
		path:     parts[1],
		protocol: parts[2],
		headers:  headers,
		body:     body,
	}, nil
}

// readContentLengthBody reads exactly Content-Length bytes. It returns
// nil when there is no Content-Length header.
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

// writeRequest sends the request to upstream and flushes it.
func writeRequest(writer *bufio.Writer, req *request) error {
	if _, err := fmt.Fprintf(writer, "%s %s %s\r\n", req.method, req.path, req.protocol); err != nil {
		return err
	}

	if err := writeHeaders(writer, req.headers); err != nil {
		return err
	}

	if _, err := writer.Write(req.body); err != nil {
		return err
	}

	return writer.Flush()
}

// readResponseHead reads the status line and headers from upstream,
// leaving the body unread in the reader.
func readResponseHead(reader *bufio.Reader) (*responseHead, error) {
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

	return &responseHead{statusLine: statusLine, statusCode: statusCode, headers: headers}, nil
}

// parseStatusCode gets the code from a status line like "HTTP/1.1 204 No Content".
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

// writeResponseHead sends the status line and headers to the client.
// It does not flush: the body writer is responsible for that.
func writeResponseHead(writer *bufio.Writer, resp *responseHead) error {
	if _, err := writer.WriteString(resp.statusLine); err != nil {
		return err
	}

	return writeHeaders(writer, resp.headers)
}

// forwardResponseBody streams the response body to the client.
// It reports mustClose = true when the body had no length, so its end was
// marked only by upstream closing: the client connection must close too.
func forwardResponseBody(upstreamReader *bufio.Reader, clientWriter *bufio.Writer, resp *responseHead, requestMethod string) (mustClose bool, err error) {
	// Send the status line and headers now, so the client is not kept
	// waiting for them while the body is still on its way.
	if err := clientWriter.Flush(); err != nil {
		return true, err
	}

	// 1. Responses that never have a body, whatever their headers say
	if responseHasNoBody(requestMethod, resp.statusCode) {
		return false, nil
	}

	// 2. Chunked body: the 0 chunk marks the end
	if strings.EqualFold(resp.headers["transfer-encoding"], "chunked") {
		return false, forwardChunkedBody(upstreamReader, clientWriter)
	}

	// 3. Body of known length (0 means an empty body: nothing to copy)
	if contentLength := resp.headers["content-length"]; contentLength != "" {
		bodySize, err := strconv.ParseInt(contentLength, 10, 64)
		if err != nil || bodySize < 0 {
			return true, fmt.Errorf("invalid response content-length")
		}

		if _, err := io.CopyN(clientWriter, upstreamReader, bodySize); err != nil {
			return true, err
		}

		return false, clientWriter.Flush()
	}

	// 4. No framing at all: the body ends when upstream closes the connection.
	// The client can only see that end if we close its connection as well.
	if _, err := io.Copy(clientWriter, upstreamReader); err != nil {
		return true, err
	}

	return true, clientWriter.Flush()
}

// responseHasNoBody reports whether a response can never carry a body:
// any response to HEAD, and 1xx, 204 and 304 responses.
func responseHasNoBody(requestMethod string, statusCode int) bool {
	if requestMethod == "HEAD" {
		return true
	}

	isInformational := statusCode >= 100 && statusCode < 200

	return isInformational || statusCode == 204 || statusCode == 304
}

// forwardChunkedBody copies a chunked body from upstream to the client
// unchanged, including the final zero-size chunk and any trailers.
func forwardChunkedBody(upstreamReader *bufio.Reader, clientWriter *bufio.Writer) error {
	for {
		// 1. Read and forward the chunk size line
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

		// 2. Zero-sized chunk means the body is finished
		if chunkSize == 0 {
			if err := forwardTrailers(upstreamReader, clientWriter); err != nil {
				return err
			}
			return clientWriter.Flush()
		}

		// 3. Forward the chunk data and its trailing CRLF
		if err := forwardChunkData(upstreamReader, clientWriter, chunkSize); err != nil {
			return err
		}

		// 4. Send this chunk to the client now instead of waiting for the buffer to fill
		if err := clientWriter.Flush(); err != nil {
			return err
		}
	}
}

// parseChunkSize parses the hex size from a chunk size line,
// ignoring any chunk extensions after ';'.
func parseChunkSize(sizeLine string) (int64, error) {
	sizeText := strings.TrimSpace(sizeLine)
	sizeText = strings.SplitN(sizeText, ";", 2)[0]

	return strconv.ParseInt(sizeText, 16, 64)
}

// forwardChunkData copies chunkSize bytes of data plus the CRLF that ends the chunk.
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

// forwardTrailers copies trailer lines after the last chunk,
// up to and including the empty line that ends the body.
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

// readHeaders reads header lines until the empty line that ends them.
// Header names are lowercased.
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

// writeHeaders writes each header followed by the empty line that ends them.
func writeHeaders(writer *bufio.Writer, headers map[string]string) error {
	for key, val := range headers {
		if _, err := fmt.Fprintf(writer, "%s: %s\r\n", key, val); err != nil {
			return err
		}
	}

	_, err := writer.WriteString("\r\n")
	return err
}

// removeHopByHopHeaders deletes the headers that only apply to one connection.
// Deleting a key that isn't in the map does nothing, so no check is needed.
func removeHopByHopHeaders(headers map[string]string) {
	for _, name := range hopByHopHeaders {
		delete(headers, name)
	}
}

func handleSingleRequest(reader *bufio.Reader, conn net.Conn) (bool, error) {
	isLast := false

	// 1. Read the request from the client, within clientReadTimeout
	if err := conn.SetReadDeadline(time.Now().Add(clientReadTimeout)); err != nil {
		return isLast, err
	}

	req, err := readRequest(reader)
	if err != nil {
		// The client closed the connection between requests, or sent nothing
		// before clientReadTimeout: both are a normal goodbye.
		if errors.Is(err, io.EOF) || errors.Is(err, os.ErrDeadlineExceeded) {
			return true, nil
		}
		return isLast, err
	}

	if strings.EqualFold(req.headers["connection"], "close") {
		isLast = true
	}

	removeHopByHopHeaders(req.headers)

	// 2–4. Send the request upstream and read the response head.
	// Nothing has reached the client yet, so a timeout can still become a 504.
	upstream, resp, err := sendToUpstream(req)
	if err != nil {
		if errors.Is(err, os.ErrDeadlineExceeded) {
			writeGatewayTimeout(conn)
		}
		return true, err
	}

	// Done with this request: put the upstream connection back in the pool
	// if it ended cleanly, otherwise close it.
	reusable := false
	defer func() {
		if reusable {
			setConnectionToPool(upstream)
		} else {
			upstream.conn.Close()
		}
	}()

	upstreamWantsClose := strings.EqualFold(resp.headers["connection"], "close")
	if upstreamWantsClose {
		isLast = true
	}
	removeHopByHopHeaders(resp.headers)

	// 5. Forward the response status line and headers to the client
	clientWriter := bufio.NewWriter(conn)

	if err := writeResponseHead(clientWriter, resp); err != nil {
		return isLast, err
	}

	// 6. Forward the response body to the client.
	// From here, a stalled upstream fails after upstreamIdleTimeout with no data.
	upstream.timeoutReader.timeout = upstreamIdleTimeout

	mustClose, err := forwardResponseBody(upstream.reader, clientWriter, resp, req.method)
	if err != nil {
		return true, err
	}

	if !mustClose && !upstreamWantsClose {
		reusable = true
	}

	return isLast || mustClose, nil
}

// Pooling
type upstreamConn struct {
	conn          net.Conn
	reader        *bufio.Reader
	timeoutReader *deadlineReader
}

var pool = make(chan *upstreamConn, 20)

// getConnectionFromPool reuses an idle upstream connection if the pool has
// one (reused = true), otherwise it dials a new one.
func getConnectionFromPool() (uc *upstreamConn, reused bool, err error) {
	select {
	case uc := <-pool:
		return uc, true, nil
	default:
		uc, err := dialUpstream()
		return uc, false, err
	}
}

// setConnectionToPool keeps an idle upstream connection for reuse.
// If the pool is already full, the connection is closed instead.
func setConnectionToPool(uc *upstreamConn) {
	select {
	case pool <- uc:
		// There was room: the connection now waits in the pool.
	default:
		// Pool full: we don't need another idle connection.
		uc.conn.Close()
	}
}

// closePool closes every idle upstream connection left in the pool.
func closePool() {
	for {
		select {
		case uc := <-pool:
			uc.conn.Close()
		default:
			return // pool is empty
		}
	}
}

// dialUpstream opens a new upstream connection and builds its readers.
func dialUpstream() (*upstreamConn, error) {
	upstream, err := net.DialTimeout("tcp", upstreamAddr, upstreamDialTimeout)
	if err != nil {
		return nil, err
	}

	timeoutReader := &deadlineReader{conn: upstream, timeout: upstreamHeaderTimeout}
	return &upstreamConn{
		conn:          upstream,
		timeoutReader: timeoutReader,
		reader:        bufio.NewReader(timeoutReader),
	}, nil
}

// sendToUpstream sends the request and reads the response head.
// A pooled connection may have been closed by upstream while it sat idle
// (stale). If so, it retries once on a freshly dialed connection.
// On error, the upstream connection is already closed.
func sendToUpstream(req *request) (*upstreamConn, *responseHead, error) {
	uc, reused, err := getConnectionFromPool()
	if err != nil {
		return nil, nil, err
	}

	resp, err := writeRequestReadHead(uc, req)

	// Retry only a reused connection, and not on a timeout:
	// a timeout means upstream is alive but slow (that's the 504 case).
	if err != nil && reused && !errors.Is(err, os.ErrDeadlineExceeded) {
		uc.conn.Close()

		uc, err = dialUpstream()
		if err != nil {
			return nil, nil, err
		}

		resp, err = writeRequestReadHead(uc, req)
	}

	if err != nil {
		uc.conn.Close()
		return nil, nil, err
	}

	return uc, resp, nil
}

// writeRequestReadHead does one attempt on one upstream connection:
// write the request, then read the response status line and headers.
func writeRequestReadHead(uc *upstreamConn, req *request) (*responseHead, error) {
	uc.timeoutReader.timeout = upstreamHeaderTimeout

	if err := writeRequest(bufio.NewWriter(uc.conn), req); err != nil {
		return nil, err
	}

	return readResponseHead(uc.reader)
}
