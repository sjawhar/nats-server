// Copyright 2026 The NATS Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//go:build !skip_js_tests && !skip_js_cluster_tests

package server

import (
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

// The stream that stores the deliver subject is created after the restore has read the consumers.
func TestJetStreamClusterRestoreConsumerWhileStreamTakesDeliverSubject(t *testing.T) {
	t.Run("same-stream", func(t *testing.T) { testRestoreConsumerWhileStreamTakesDeliverSubject(t, false) })
	t.Run("stream-made-again", func(t *testing.T) { testRestoreConsumerWhileStreamTakesDeliverSubject(t, true) })
}

func testRestoreConsumerWhileStreamTakesDeliverSubject(t *testing.T, again bool) {
	c := createJetStreamClusterExplicit(t, "R3S", 3)
	defer c.shutdown()
	nc, js := jsClientConnect(t, c.randomServer())
	defer nc.Close()

	_, err := js.AddStream(&nats.StreamConfig{Name: "A", Subjects: []string{"a"}, Replicas: 3})
	require_NoError(t, err)
	for name, deliver := range map[string]string{"GOOD": "out", "BAD": "x.1"} {
		require_NoError(t, upsertPushConsumer(t, nc, "A", ConsumerConfig{Durable: name, DeliverSubject: deliver}))
	}
	// Random data, so that compression can't put the messages into one block with the consumers.
	for range 8 {
		data := make([]byte, 512*1024)
		_, err = rand.Read(data)
		require_NoError(t, err)
		_, err = js.Publish("a", data)
		require_NoError(t, err)
	}
	cfg, state, archive := performStreamBackup(t, nc, "A")
	require_NoError(t, js.DeleteStream("A"))

	req, err := json.Marshal(&JSApiStreamRestoreRequest{Config: cfg, State: state})
	require_NoError(t, err)
	msg, err := nc.Request(fmt.Sprintf(JSApiStreamRestoreT, "A"), req, 5*time.Second)
	require_NoError(t, err)
	var resp JSApiStreamRestoreResponse
	require_NoError(t, json.Unmarshal(msg.Data, &resp))
	require_True(t, resp.Error == nil)
	upload := func(data []byte) {
		t.Helper()
		for chunk := range slices.Chunk(data, 128*1024) {
			_, err := nc.Request(resp.DeliverSubject, chunk, 5*time.Second)
			require_NoError(t, err)
		}
	}
	held := len(archive) - 512*1024
	upload(archive[:held])
	checkFor(t, 10*time.Second, 50*time.Millisecond, func() error {
		for _, s := range c.servers {
			if mset, err := s.globalAccount().lookupStream("A"); err == nil && mset.lookupConsumer("BAD") != nil {
				return nil
			}
		}
		return errors.New("the restore has not read the consumers")
	})
	_, err = js.AddStream(&nats.StreamConfig{Name: "X", Subjects: []string{"x.>"}, Replicas: 3})
	require_NoError(t, err)
	upload(archive[held:])
	_, err = nc.Request(resp.DeliverSubject, nil, 5*time.Second)
	require_NoError(t, err)

	checkFor(t, 20*time.Second, 100*time.Millisecond, func() error {
		if si, err := js.StreamInfo("A"); err != nil {
			return err
		} else if si.State.Msgs != 8 {
			return fmt.Errorf("expected 8 messages, got %d", si.State.Msgs)
		}
		_, err := js.ConsumerInfo("A", "GOOD")
		return err
	})
	// The restoring server asked for both consumers at once, and asks again after 5 seconds.
	time.Sleep(6 * time.Second)
	if _, err = js.ConsumerInfo("A", "BAD"); !errors.Is(err, nats.ErrConsumerNotFound) {
		t.Fatalf("RESTORED_DELIVER: expected that BAD is not assigned, got %v", err)
	}
	si, err := js.StreamInfo("X")
	require_NoError(t, err)
	require_Equal(t, si.State.Msgs, 0)

	if again {
		// Between two requests of the restoring server, which are 5 seconds apart.
		start := time.Now()
		require_NoError(t, js.DeleteStream("A"))
		_, err = js.AddStream(&nats.StreamConfig{Name: "A", Subjects: []string{"a"}, Replicas: 3})
		require_NoError(t, err)
		require_NoError(t, js.DeleteStream("X"))
		if took := time.Since(start); took > 3*time.Second {
			t.Skipf("the streams took %v, so a request can have come in between", took)
		}
		for end := time.Now().Add(11 * time.Second); time.Now().Before(end); time.Sleep(250 * time.Millisecond) {
			if _, err = js.ConsumerInfo("A", "BAD"); !errors.Is(err, nats.ErrConsumerNotFound) {
				t.Fatalf("RESTORED_AGAIN: expected that the new stream has no consumer, got %v", err)
			}
		}
		return
	}

	require_NoError(t, js.DeleteStream("X"))
	checkFor(t, 20*time.Second, 100*time.Millisecond, func() error {
		_, err := js.ConsumerInfo("A", "BAD")
		return err
	})
}

// The leader compares the stream of the request with the one that it knows, as the stream can be created again on the way.
func TestJetStreamClusterConsumerAssignmentCreateNamesStream(t *testing.T) {
	c := createJetStreamClusterExplicit(t, "R3S", 3)
	defer c.shutdown()
	nc, js := jsClientConnect(t, c.randomServer())
	defer nc.Close()

	_, err := js.AddStream(&nats.StreamConfig{Name: "TEST", Subjects: []string{"foo"}, Replicas: 3})
	require_NoError(t, err)
	s := c.randomServer()
	var created time.Time
	checkFor(t, 5*time.Second, 50*time.Millisecond, func() error {
		sjs := s.getJetStream()
		sjs.mu.RLock()
		defer sjs.mu.RUnlock()
		sa := sjs.streamAssignment(globalAccountName, "TEST")
		if sa == nil {
			return errors.New("no stream assignment yet")
		}
		created = sa.Created
		return nil
	})

	request := func(name string, stream time.Time, state *ConsumerState) {
		t.Helper()
		cfg, err := json.Marshal(&ConsumerConfig{Durable: name, Name: name, AckPolicy: AckExplicit, Replicas: 3})
		require_NoError(t, err)
		s.sendConsumerAssignmentCreate(&consumerAssignmentCreate{
			Account:  globalAccountName,
			Stream:   "TEST",
			Consumer: name,
			Created:  time.Now().UTC(),
			Config:   cfg,
			State:    state,
			stream:   consumerAssignmentStream{Created: stream},
		})
	}
	// Plain and compressed. The leader handles the requests in this order.
	for i, state := range []*ConsumerState{nil, {}} {
		other, same := fmt.Sprintf("OTHER%d", i), fmt.Sprintf("SAME%d", i)
		request(other, created.Add(-time.Nanosecond), state)
		request(same, created, state)
		checkFor(t, 10*time.Second, 100*time.Millisecond, func() error {
			_, err := js.ConsumerInfo("TEST", same)
			return err
		})
		if _, err := js.ConsumerInfo("TEST", other); !errors.Is(err, nats.ErrConsumerNotFound) {
			t.Fatalf("OTHER_STREAM: expected that %s is not assigned, got %v", other, err)
		}
	}
}
