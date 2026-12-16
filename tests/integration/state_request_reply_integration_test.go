//go:build integration
// +build integration

package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/Telecominfraproject/olg-nats-agent-core/agentcore"
	"github.com/nats-io/nats.go"
)

func TestStateRequestReplyIntegration(t *testing.T) {
	srv := startTestNATSServer(t)

	cfg := newIntegrationConfig(srv.URL, uniqueName("state-kv"), true)
	requester, err := agentcore.New(cfg)
	if err != nil {
		t.Fatalf("New requester failed: %v", err)
	}
	responder, err := agentcore.New(cfg)
	if err != nil {
		t.Fatalf("New responder failed: %v", err)
	}
	startCtx, startCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer startCancel()
	if err := requester.Start(startCtx); err != nil {
		t.Fatalf("requester.Start failed: %v", err)
	}
	defer func() { _ = requester.Close(context.Background()) }()
	if err := responder.Start(startCtx); err != nil {
		t.Fatalf("responder.Start failed: %v", err)
	}
	defer func() { _ = responder.Close(context.Background()) }()

	// 1. No responders -> nats.ErrNoResponders
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	_, err = requester.RequestState(ctx, "vyos")
	cancel()
	if !errors.Is(err, nats.ErrNoResponders) {
		t.Fatalf("expected nats.ErrNoResponders, got %v", err)
	}

	// 2. Successful round-trip via RegisterStateGetHandler + RequestState
	var mode string
	err = responder.RegisterStateGetHandler("vyos", func(ctx context.Context) (agentcore.StateEnvelope, error) {
		switch mode {
		case "error":
			return agentcore.StateEnvelope{}, errors.New("collector failed")
		case "slow":
			select {
			case <-time.After(500 * time.Millisecond):
				return agentcore.StateEnvelope{}, nil
			case <-ctx.Done():
				return agentcore.StateEnvelope{}, ctx.Err()
			}
		default:
			return agentcore.StateEnvelope{
				Version:   "1.0",
				Target:    "vyos",
				UUID:      "u-123",
				Timestamp: time.Now().UTC(),
				Payload:   json.RawMessage(`{"ok":true}`),
			}, nil
		}
	})
	if err != nil {
		t.Fatalf("RegisterStateGetHandler failed: %v", err)
	}

	ctx, cancel = context.WithTimeout(context.Background(), 2*time.Second)
	env, err := requester.RequestState(ctx, "vyos")
	cancel()
	if err != nil {
		t.Fatalf("RequestState success path failed: %v", err)
	}
	if env.Target != "vyos" || env.UUID != "u-123" {
		t.Fatalf("unexpected envelope: %+v", env)
	}

	// 3. Structured error (*agentcore.StateGetError)
	mode = "error"
	ctx, cancel = context.WithTimeout(context.Background(), 2*time.Second)
	_, err = requester.RequestState(ctx, "vyos")
	cancel()
	var sgErr *agentcore.StateGetError
	if !errors.As(err, &sgErr) || sgErr.Code != agentcore.CodeCollectionFailed {
		t.Fatalf("expected *StateGetError(%q), got %v", agentcore.CodeCollectionFailed, err)
	}

	// 4. Caller timeout -> context.DeadlineExceeded
	mode = "slow"
	ctx, cancel = context.WithTimeout(context.Background(), 50*time.Millisecond)
	_, err = requester.RequestState(ctx, "vyos")
	cancel()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded, got %v", err)
	}

	// 5. Malformed response -> ErrMalformedStateGetReply
	rawNC, err := nats.Connect(srv.URL)
	if err != nil {
		t.Fatalf("raw nats.Connect failed: %v", err)
	}
	defer rawNC.Close()
	if _, err := rawNC.Subscribe("state.get.other", func(m *nats.Msg) {
		_ = m.Respond([]byte(`{"version":"1.0","target":"wrong","state":{"version":"1.0","target":"wrong","uuid":"1","timestamp":"2026-01-01T00:00:00Z","payload":{}}}`))
	}); err != nil {
		t.Fatalf("raw Subscribe failed: %v", err)
	}
	_ = rawNC.Flush()

	ctx, cancel = context.WithTimeout(context.Background(), 2*time.Second)
	_, err = requester.RequestState(ctx, "other")
	cancel()
	if !errors.Is(err, agentcore.ErrMalformedStateGetReply) {
		t.Fatalf("expected ErrMalformedStateGetReply, got %v", err)
	}
}

func TestStateReconnectAndConfigureIsolationIntegration(t *testing.T) {
	srv := startTestNATSServer(t)

	cfg := newIntegrationConfig(srv.URL, uniqueName("state-iso-kv"), true)
	sender, err := agentcore.New(cfg)
	if err != nil {
		t.Fatalf("New sender failed: %v", err)
	}
	worker, err := agentcore.New(cfg)
	if err != nil {
		t.Fatalf("New worker failed: %v", err)
	}

	startCtx, startCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer startCancel()
	if err := sender.Start(startCtx); err != nil {
		t.Fatalf("sender.Start failed: %v", err)
	}
	defer func() { _ = sender.Close(context.Background()) }()
	if err := worker.Start(startCtx); err != nil {
		t.Fatalf("worker.Start failed: %v", err)
	}
	defer func() { _ = worker.Close(context.Background()) }()

	// 1. Saturate all 5 state.get workers and verify configure/action isolation
	entered := make(chan struct{}, 5)
	release := make(chan struct{})
	if err := worker.RegisterStateGetHandler("vyos", func(ctx context.Context) (agentcore.StateEnvelope, error) {
		entered <- struct{}{}
		select {
		case <-release:
			return agentcore.StateEnvelope{
				Version:   "1.0",
				Target:    "vyos",
				UUID:      "u-post",
				Timestamp: time.Now().UTC(),
				Payload:   json.RawMessage(`{"ok":true}`),
			}, nil
		case <-ctx.Done():
			return agentcore.StateEnvelope{}, ctx.Err()
		}
	}); err != nil {
		t.Fatalf("RegisterStateGetHandler failed: %v", err)
	}

	cfgReceived := make(chan struct{}, 1)
	if err := worker.RegisterConfigureHandler("vyos", func(_ context.Context, _ agentcore.ConfigureNotification) error {
		cfgReceived <- struct{}{}
		return nil
	}); err != nil {
		t.Fatalf("RegisterConfigureHandler failed: %v", err)
	}

	actionReceived := make(chan struct{}, 1)
	if err := worker.RegisterActionHandler("vyos", "ping", func(_ context.Context, _ agentcore.ActionCommand) error {
		actionReceived <- struct{}{}
		return nil
	}); err != nil {
		t.Fatalf("RegisterActionHandler failed: %v", err)
	}

	stateReceived := make(chan string, 2)
	if err := sender.RegisterStateHandler("vyos", func(_ context.Context, env agentcore.StateEnvelope) error {
		stateReceived <- env.UUID
		return nil
	}); err != nil {
		t.Fatalf("RegisterStateHandler failed: %v", err)
	}

	satResults := make(chan error, 5)
	for i := 0; i < 5; i++ {
		go func() {
			c, cancel := context.WithTimeout(context.Background(), 4*time.Second)
			defer cancel()
			_, reqErr := sender.RequestState(c, "vyos")
			satResults <- reqErr
		}()
	}
	for i := 0; i < 5; i++ {
		select {
		case <-entered:
		case <-time.After(3 * time.Second):
			close(release)
			t.Fatalf("timed out waiting for worker %d/5 to enter handler", i+1)
		}
	}

	// 6th request during saturation must immediately receive CodeServiceBusy over NATS
	busyCtx, busyCancel := context.WithTimeout(context.Background(), 2*time.Second)
	_, busyErr := sender.RequestState(busyCtx, "vyos")
	busyCancel()
	var busySGErr *agentcore.StateGetError
	if !errors.As(busyErr, &busySGErr) || busySGErr.Code != agentcore.CodeServiceBusy {
		close(release)
		t.Fatalf("expected 6th RequestState to return *StateGetError(%q), got %v", agentcore.CodeServiceBusy, busyErr)
	}

	// Configure and action must both succeed immediately while all 5 state workers are blocked
	cfgCtx, cfgCancel := context.WithTimeout(context.Background(), 2*time.Second)
	_, err = sender.SubmitConfigure(cfgCtx, agentcore.ConfigureCommand{
		Version:   "1.0",
		RPCID:     "rpc-cfg-iso-1",
		Target:    "vyos",
		UUID:      "cfg-1",
		Payload:   json.RawMessage(`{"hostname":"router-1"}`),
		Timestamp: time.Now().UTC(),
	})
	cfgCancel()
	if err != nil {
		close(release)
		t.Fatalf("SubmitConfigure failed under state worker saturation: %v", err)
	}
	select {
	case <-cfgReceived:
	case <-time.After(2 * time.Second):
		close(release)
		t.Fatal("configure handler was blocked by saturated state.get workers")
	}

	actCtx, actCancel := context.WithTimeout(context.Background(), 2*time.Second)
	_, err = sender.SubmitAction(actCtx, agentcore.ActionCommand{
		Version:     "1.0",
		RPCID:       "rpc-act-iso-1",
		Target:      "vyos",
		CommandType: "action",
		Action:      "ping",
		Payload:     json.RawMessage(`{"host":"127.0.0.1"}`),
		Timestamp:   time.Now().UTC(),
	})
	actCancel()
	if err != nil {
		close(release)
		t.Fatalf("SubmitAction failed under state worker saturation: %v", err)
	}
	select {
	case <-actionReceived:
	case <-time.After(2 * time.Second):
		close(release)
		t.Fatal("action handler was blocked by saturated state.get workers")
	}

	close(release)
	for i := 0; i < 5; i++ {
		select {
		case reqErr := <-satResults:
			if reqErr != nil {
				t.Fatalf("saturated RequestState %d/5 failed: %v", i+1, reqErr)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("timed out waiting for saturated RequestState %d/5 result", i+1)
		}
	}

	// 2. Broker restart -> wait for reconnect & subscription restoration -> verify PublishState & RequestState
	srv.restart(t)

	reconnDeadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(reconnDeadline) {
		if sender.Health().State == agentcore.StateConnected && worker.Health().State == agentcore.StateConnected {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if sender.Health().State != agentcore.StateConnected || worker.Health().State != agentcore.StateConnected {
		t.Fatalf("clients did not reconnect after broker restart (sender=%s, worker=%s)", sender.Health().State, worker.Health().State)
	}

	pubCtx, pubCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer pubCancel()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		err = worker.PublishState(pubCtx, agentcore.StateEnvelope{
			Version:   "1.0",
			Target:    "vyos",
			UUID:      "post-restart-1",
			Timestamp: time.Now().UTC(),
			Payload:   json.RawMessage(`{"restored":true}`),
		})
		if err == nil {
			select {
			case gotUUID := <-stateReceived:
				if gotUUID == "post-restart-1" {
					goto stateRestored
				}
			case <-time.After(200 * time.Millisecond):
			}
		} else {
			time.Sleep(100 * time.Millisecond)
		}
	}
	t.Fatalf("timed out waiting for restored state subscription after broker restart (last publish err=%v)", err)

stateRestored:
	// Verify state.get subscription is also restored after broker restart
	var postEnv agentcore.StateEnvelope
	reqDeadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(reqDeadline) {
		rCtx, rCancel := context.WithTimeout(context.Background(), 2*time.Second)
		postEnv, err = sender.RequestState(rCtx, "vyos")
		rCancel()
		if err == nil {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("RequestState after broker restart failed: %v", err)
	}
	if postEnv.Target != "vyos" || postEnv.UUID != "u-post" {
		t.Fatalf("unexpected post-restart RequestState envelope: %+v", postEnv)
	}
}
