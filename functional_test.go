/*
Copyright 2018-Present Couchbase, Inc.

Use of this software is governed by the Business Source License included in
the file licenses/BSL-Couchbase.txt.  As of the Change Date specified in that
file, in accordance with the Business Source License, use of this software will
be governed by the Apache License, Version 2.0, included in the file
licenses/APL2.txt.
*/

package blip

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"expvar"
	"fmt"
	"hash/crc32"
	"log"
	"math/rand"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Round trip a high number of messages over a loopback websocket
// It was originally an attempt to repro SG issue https://github.com/couchbase/sync_gateway/issues/3221 isolated
// to go-blip.  This test was not able to repro that particular error, but is useful in it's own right as a
// regression test or starting point for other test cases that require two peers running over an actual websocket,
// aka a "functional test".
func TestEchoRoundTrip(t *testing.T) {

	blipContextEchoServer, err := NewContext(defaultContextOptions)
	if err != nil {
		t.Fatal(err)
	}

	receivedRequests := sync.WaitGroup{}

	// ----------------- Setup Echo Server  -------------------------

	// Create a blip profile handler to respond to echo requests and then abruptly close the socket
	dispatchEcho := func(request *Message) {
		defer receivedRequests.Done()
		body, err := request.Body()
		if err != nil {
			log.Printf("ERROR reading body of %s: %s", request, err)
			return
		}
		if request.Properties["Content-Type"] != "application/octet-stream" {
			t.Fatalf("Incorrect properties: %#x", request.Properties)
		}
		if response := request.Response(); response != nil {
			response.SetBody(body)
			response.Properties["Content-Type"] = request.Properties["Content-Type"]
		}

	}

	// Blip setup
	blipContextEchoServer.HandlerForProfile["BLIPTest/EchoData"] = dispatchEcho
	blipContextEchoServer.LogMessages = false
	blipContextEchoServer.LogFrames = false

	// Websocket Server
	server := blipContextEchoServer.WebSocketServer()

	// HTTP Handler wrapping websocket server
	mux := http.NewServeMux()
	mux.Handle("/blip", server)
	listener, err := net.Listen("tcp", ":0")
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		t.Error(http.Serve(listener, mux))
	}()

	// ----------------- Setup Echo Client ----------------------------------------

	blipContextEchoClient, err := NewContext(defaultContextOptions)
	if err != nil {
		t.Fatal(err)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	destUrl := fmt.Sprintf("ws://localhost:%d/blip", port)
	sender, err := blipContextEchoClient.Dial(destUrl)
	if err != nil {
		t.Fatalf("Error opening WebSocket: %v", err)
	}

	numRequests := 100
	receivedRequests.Add(numRequests)

	for i := 0; i < numRequests; i++ {

		// Create echo request
		echoRequest := NewRequest()
		echoRequest.SetProfile("BLIPTest/EchoData")
		echoRequest.Properties["Content-Type"] = "application/octet-stream"
		echoRequest.SetBody([]byte("hello"))

		// Send echo request
		sent := sender.Send(echoRequest)
		assert.True(t, sent)

		// Have multiple readers simultaneously trying to fetch multiple responses for each message and assert on the body.
		// reliably triggers races on m.Response and response.Body that have been seen only rarely in Sync Gateway testing.
		for i := 0; i < 5; i++ {
			go func() {
				for j := 0; j < 10; j++ {
					go func(m *Message) {
						response := m.Response()
						if response == nil {
							t.Errorf("unexpected nil message response")
							return
						}
						responseBody, err := response.Body()
						assert.True(t, err == nil)
						assert.Equal(t, "hello", string(responseBody))
					}(echoRequest)
				}
			}()
		}

	}

	// Wait until all requests were sent and responded to
	receivedRequests.Wait()

}

// TestSenderPing ensures a client configured with a WebsocketPingInterval sends ping frames on an otherwise idle connection.
func TestSenderPing(t *testing.T) {

	// server
	serverCtx, err := NewContext(defaultContextOptions)
	if err != nil {
		t.Fatal(err)
	}
	server := serverCtx.WebSocketServer()

	mux := http.NewServeMux()
	mux.Handle("/blip", server)
	listener, err := net.Listen("tcp", ":0")
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		t.Error(http.Serve(listener, mux))
	}()

	// client
	clientCtx, err := NewContext(defaultContextOptions)
	if err != nil {
		t.Fatal(err)
	}
	clientCtx.LogMessages = true
	clientCtx.LogFrames = true
	clientCtx.WebsocketPingInterval = time.Millisecond * 10

	port := listener.Addr().(*net.TCPAddr).Port
	destUrl := fmt.Sprintf("ws://localhost:%d/blip", port)

	// client hasn't connected yet, stats are uninitialized
	assert.Equal(t, int64(0), expvarToInt64(goblipExpvar.Get("sender_ping_count")))
	assert.Equal(t, int64(0), expvarToInt64(goblipExpvar.Get("goroutines_sender_ping")))

	sender, err := clientCtx.Dial(destUrl)
	if err != nil {
		t.Fatalf("Error opening WebSocket: %v", err)
	}

	time.Sleep(time.Millisecond * 50)

	// an active ping goroutine with at least 1 ping sent for the above sleep
	assert.Equal(t, int64(1), expvarToInt64(goblipExpvar.Get("goroutines_sender_ping")))
	assert.True(t, expvarToInt64(goblipExpvar.Get("sender_ping_count")) > 0)

	sender.Close()

	// ensure the sender's ping goroutine has exited
	assert.Equal(t, int64(0), expvarToInt64(goblipExpvar.Get("goroutines_sender_ping")))
}

func expvarToInt64(v expvar.Var) int64 {
	if v == nil {
		return 0
	}
	i, _ := strconv.ParseInt(v.String(), 10, 64)
	return i
}

func BenchmarkMessage(b *testing.B) {

	blipServer, err := NewContext(defaultContextOptions)
	require.NoError(b, err)

	handleMessage := func(request *Message) {
		_, err := request.Body()
		if err != nil {
			b.Fatalf("Failed to read body: %v", err)
		}
		response := request.Response()
		response.SetBody([]byte("[]"))
	}

	profileName := "Profile"

	// Blip setup
	blipServer.HandlerForProfile[profileName] = handleMessage

	// Websocket Server
	server := blipServer.WebSocketServer()

	// HTTP Handler wrapping websocket server
	mux := http.NewServeMux()
	mux.Handle("/blip", server)
	listener, err := net.Listen("tcp", ":0")
	require.NoError(b, err)
	go func() {
		require.NoError(b, http.Serve(listener, mux))
	}()

	blipContextClient, err := NewContext(defaultContextOptions)
	require.NoError(b, err)
	blipContextClient.LogMessages = true
	blipContextClient.LogFrames = true
	port := listener.Addr().(*net.TCPAddr).Port
	destUrl := fmt.Sprintf("ws://localhost:%d/blip", port)
	sender, err := blipContextClient.Dial(destUrl)
	require.NoError(b, err)

	b.ResetTimer()
	for range b.N {
		request := NewRequest()
		request.SetProfile(profileName)
		request.SetBody([]byte("hello"))

		if sender.Send(request) != true {
			b.Fatalf("Failed to send message")
		}
		// block to read request
		_ = request.Response()

	}
}

// startTestServer runs a BLIP server for the duration of the test, and returns its URL and a channel of its fatal errors.
func startTestServer(t *testing.T, serverCtx *Context) (string, <-chan error) {
	fatalErrors := make(chan error, 1)
	serverCtx.FatalErrorHandler = func(err error) { fatalErrors <- err }
	server := httptest.NewServer(serverCtx.WebSocketServer())
	t.Cleanup(server.Close)
	return "ws" + strings.TrimPrefix(server.URL, "http"), fatalErrors
}

func TestMaxMessageSize(t *testing.T) {
	const (
		maxMessageSize = 100 * 1024
		sizeProfile    = "size"
		bodyProfile    = "body"
	)
	random := make([]byte, 2*maxMessageSize)
	_, _ = rand.New(rand.NewSource(1)).Read(random)
	zeros := make([]byte, 100*maxMessageSize)

	testCases := []struct {
		name           string
		maxMessageSize int
		body           []byte
		closed         bool
	}{
		{name: "empty", maxMessageSize: maxMessageSize},
		{name: "one frame", maxMessageSize: maxMessageSize, body: random[:100]},
		{name: "many frames", maxMessageSize: maxMessageSize, body: random[:maxMessageSize-100]},
		{name: "zeros", maxMessageSize: maxMessageSize, body: zeros[:maxMessageSize-100]},
		{name: "many frames above max", maxMessageSize: maxMessageSize, body: random, closed: true},
		{name: "zeros above max", maxMessageSize: maxMessageSize, body: zeros, closed: true},
		{name: "no max", body: zeros},
	}
	for _, tc := range testCases {
		for _, compressed := range []bool{true, false} {
			for _, profile := range []string{sizeProfile, bodyProfile} {
				t.Run(fmt.Sprintf("%s compressed=%t %s", tc.name, compressed, profile), func(t *testing.T) {
					limitedOptions := ContextOptions{ProtocolIds: defaultContextOptions.ProtocolIds, MaxMessageSize: tc.maxMessageSize}
					serverOptions, clientOptions := limitedOptions, defaultContextOptions
					if profile == bodyProfile {
						serverOptions, clientOptions = clientOptions, serverOptions
					}
					serverCtx, err := NewContext(serverOptions)
					require.NoError(t, err)
					handled := make(chan struct{}, 2)
					serverCtx.HandlerForProfile[sizeProfile] = func(request *Message) {
						handled <- struct{}{}
						body, err := request.Body()
						assert.NoError(t, err)
						request.Response().SetBody([]byte(strconv.Itoa(len(body))))
					}
					serverCtx.HandlerForProfile[bodyProfile] = func(request *Message) {
						response := request.Response()
						response.SetCompressed(compressed)
						response.SetBody(tc.body)
					}
					url, fatalErrors := startTestServer(t, serverCtx)

					clientCtx, err := NewContext(clientOptions)
					require.NoError(t, err)
					clientClosed := make(chan struct{})
					clientCtx.OnExitCallback = func() { close(clientClosed) }
					sender, err := clientCtx.Dial(url)
					require.NoError(t, err)
					defer sender.Close()

					request := NewRequest()
					request.SetProfile(profile)
					request.SetCompressed(compressed)
					expected := tc.body
					if profile == sizeProfile {
						request.SetBody(tc.body)
						expected = []byte(strconv.Itoa(len(tc.body)))
					}
					require.True(t, sender.Send(request))

					if !tc.closed {
						body, err := request.Response().Body()
						require.NoError(t, err)
						require.True(t, bytes.Equal(expected, body))
						return
					}
					select {
					case <-clientClosed:
					case <-time.After(20 * time.Second):
						require.Fail(t, "connection was not closed")
					}
					if profile == sizeProfile {
						require.True(t, errors.Is(<-fatalErrors, ErrMessageTooLarge))
						require.Empty(t, handled)
					}
				})
			}
		}
	}
}

// TestIncompleteRequest ensures that a request is only handled once all of its frames are received.
func TestIncompleteRequest(t *testing.T) {
	serverCtx, err := NewContext(defaultContextOptions)
	require.NoError(t, err)
	handled := make(chan string, 2)
	serverCtx.DefaultHandler = func(request *Message) {
		body, _ := request.Body()
		handled <- string(body)
	}
	url, _ := startTestServer(t, serverCtx)
	conn, _, err := websocket.Dial(context.Background(), url, &websocket.DialOptions{Subprotocols: serverCtx.SupportedSubProtocols})
	require.NoError(t, err)

	asyncReaders := func() int64 {
		if count, ok := goblipExpvar.Get("goroutines_async_read").(*expvar.Int); ok {
			return count.Value()
		}
		return 0
	}
	initialReaders := asyncReaders()
	checksum := crc32.NewIEEE()
	sendFrame := func(number byte, flags frameFlags, data string) {
		_, _ = checksum.Write([]byte(data))
		frame := append([]byte{number, byte(flags)}, data...)
		frame = binary.BigEndian.AppendUint32(frame, checksum.Sum32())
		require.NoError(t, conn.Write(context.Background(), websocket.MessageBinary, frame))
	}
	requestFlags := frameFlags(RequestType) | kNoReply
	sendFrame(1, requestFlags|kMoreComing, "\x00first ")
	sendFrame(2, requestFlags|kMoreComing, "\x00second ")
	sendFrame(1, requestFlags, "request")
	require.NoError(t, conn.Close(websocket.StatusNormalClosure, ""))

	require.Equal(t, "first request", <-handled)
	require.Eventually(t, func() bool { return asyncReaders() <= initialReaders }, 10*time.Second, 10*time.Millisecond)
	require.Empty(t, handled)
}
