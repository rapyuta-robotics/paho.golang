package paho

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/eclipse/paho.golang/packets"
)

// Regression test for the 2026-08-14 rapyuta.io production wedge.
//
// routePublishPackets runs message handlers synchronously, so a handler that
// blocks keeps that worker goroutine alive. client.error() used to run
// workers.Wait() BEFORE notifying OnClientError, so a connection loss that
// occurred while a handler was blocked was never reported: with autopaho the
// ConnectionManager kept handing out the stale client (socket already closed
// by close()), AwaitConnection kept reporting the connection as up, every
// write failed with net.ErrClosed, and no reconnect was ever attempted.
//
// OnClientError must be delivered even while a worker is blocked in a
// user-provided handler.
func TestClientErrorWhileRouterHandlerBlocked(t *testing.T) {
	ts := newTestServer()
	ts.SetResponse(packets.CONNACK, &packets.Connack{
		ReasonCode: 0,
		Properties: &packets.Properties{},
	})
	go ts.Run()

	handlerEntered := make(chan struct{})
	blockForever := make(chan struct{})
	defer close(blockForever) // release the leaked handler goroutine at test end

	clientErr := make(chan error, 1)
	c := NewClient(ClientConfig{
		Conn: ts.ClientConn(),
		Router: NewSingleHandlerRouter(func(p *Publish) {
			close(handlerEntered)
			<-blockForever
		}),
		OnClientError: func(e error) { clientErr <- e },
	})
	require.NotNil(t, c)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err := c.Connect(ctx, &Connect{ClientID: "test-blocked-handler", KeepAlive: 30})
	require.NoError(t, err)

	// Deliver a PUBLISH so routePublishPackets blocks inside the handler.
	require.NoError(t, ts.SendPacket(&packets.Publish{
		Topic:   "test/blocked",
		QoS:     0,
		Payload: []byte("x"),
	}))

	select {
	case <-handlerEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("handler never invoked")
	}

	// Kill the connection: the client's incoming loop errors out.
	ts.Stop()

	select {
	case <-clientErr:
		// Connection loss reported despite the blocked worker: fixed behavior.
	case <-time.After(3 * time.Second):
		t.Fatal("OnClientError not delivered while a router handler is blocked — connection loss suppressed")
	}
}
