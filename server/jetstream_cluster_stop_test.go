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

//go:build !skip_js_tests && !skip_js_cluster_tests_4

package server

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

const stopTestStream = "TEST"

// addStopTestStream creates a replicated stream that is exactly full with the messages 1 to 10,
// the even ones on foo.0 and the odd ones on foo.1. On return every server has applied all of them and has a snapshot.
// Without one, a new leader takes a snapshot at once, and a server that starts again gets the messages' state from it.
func addStopTestStream(t *testing.T, c *cluster) {
	t.Helper()
	nc, js := jsClientConnect(t, c.randomServer())
	defer nc.Close()

	_, err := js.AddStream(&nats.StreamConfig{
		Name:              stopTestStream,
		Subjects:          []string{"foo.*"},
		Replicas:          3,
		MaxMsgsPerSubject: 5,
		MaxBytes:          10 * int64(fileStoreMsgSize("foo.0", nil, []byte("hello"))),
		AllowRollup:       true,
	})
	require_NoError(t, err)
	for i := 1; i <= 10; i++ {
		_, err = js.Publish(fmt.Sprintf("foo.%d", i%2), []byte("hello"))
		require_NoError(t, err)
	}
	checkStopTestMsgs(t, c, []uint64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10})
	checkFor(t, 10*time.Second, 50*time.Millisecond, func() error {
		for _, s := range c.servers {
			mset, err := s.globalAccount().lookupStream(stopTestStream)
			if err != nil {
				return err
			}
			n := mset.raftNode()
			if _, commit, applied := n.Progress(); commit != applied {
				return fmt.Errorf("%s applied %d of %d", s, applied, commit)
			}
			if n.NeedSnapshot() {
				if err := n.InstallSnapshot(mset.stateSnapshot(), true); err != nil {
					return err
				}
			}
		}
		return nil
	})
}

// checkStopTestMsgs waits until the store of every running server holds exactly the messages with these sequences.
func checkStopTestMsgs(t *testing.T, c *cluster, want []uint64) {
	t.Helper()
	checkFor(t, 10*time.Second, 100*time.Millisecond, func() error {
		var errs []error
		for _, s := range c.servers {
			if s.isShuttingDown() {
				continue
			}
			mset, err := s.globalAccount().lookupStream(stopTestStream)
			if err != nil {
				errs = append(errs, fmt.Errorf("%s: %w", s, err))
				continue
			}
			var state StreamState
			var smv StoreMsg
			var got []uint64
			mset.store.FastState(&state)
			for seq := max(state.FirstSeq, 1); seq <= state.LastSeq; seq++ {
				if _, err := mset.store.LoadMsg(seq, &smv); err == nil {
					got = append(got, seq)
				}
			}
			if !slices.Equal(got, want) {
				_, commit, applied := mset.raftNode().Progress()
				errs = append(errs, fmt.Errorf("%s holds %v, want %v, with %d of %d entries applied", s, got, want, applied, commit))
			}
		}
		return errors.Join(errs...)
	})
}

// closeWhileApplying makes the target apply an entry while its stream closes.
// It holds the isolation lock, which every change of the messages takes, so that the target's monitor takes the
// proposed entry and blocks in it. The lock is released once the close has told the monitor to quit. A stop has marked
// the stream as closed by then.
func closeWhileApplying(t *testing.T, c *cluster, target *Server, propose func(n RaftNode, term uint64), closeStream func()) {
	t.Helper()
	mset, err := target.globalAccount().lookupStream(stopTestStream)
	require_NoError(t, err)
	n := mset.raftNode()
	_, before, _ := n.Progress()

	mset.isolateMu.Lock()
	release := sync.OnceFunc(mset.isolateMu.Unlock)
	defer release()

	lmset, err := c.streamLeader(globalAccountName, stopTestStream).globalAccount().lookupStream(stopTestStream)
	require_NoError(t, err)
	ln := lmset.raftNode()
	propose(ln, ln.Term())
	checkFor(t, 10*time.Second, time.Millisecond, func() error {
		if _, commit, _ := n.Progress(); commit == before || n.ApplyQ().len() > 0 {
			return errors.New("the entry did not reach the target's monitor")
		}
		return nil
	})
	_, commit, _ := n.Progress()
	require_Equal(t, commit, before+1)
	// A later entry stores in the target's log that the first one is committed, as on any busy stream. A start then
	// replays the first one before it hears from the leader.
	require_NoError(t, ln.Propose(ln.Term(), stopTestDelete(2)))
	checkFor(t, 10*time.Second, time.Millisecond, func() error {
		if index, _, _ := n.Progress(); index < before+2 {
			return errors.New("the later entry did not reach the target's log")
		}
		return nil
	})

	closed := make(chan struct{})
	go func() {
		defer close(closed)
		closeStream()
	}()
	checkFor(t, 20*time.Second, time.Millisecond, func() error {
		mset.mu.RLock()
		defer mset.mu.RUnlock()
		if mset.mqch != nil {
			return errors.New("the target's monitor was not told to quit")
		}
		return nil
	})
	release()
	released := time.Now()
	select {
	case <-closed:
		t.Logf("Closed %v after the entry could go on", time.Since(released).Round(time.Millisecond))
	case <-time.After(20 * time.Second):
		t.Fatal("The close did not end")
	}
	checkFor(t, 5*time.Second, 10*time.Millisecond, func() error {
		if mset.isMonitorRunning() {
			return errors.New("the target's monitor still runs")
		}
		return nil
	})
}

func stopTestDelete(seq uint64) []byte {
	return encodeMsgDelete(&streamMsgDelete{Stream: stopTestStream, Seq: seq, NoErase: true})
}

func stopTestErase(seq uint64) []byte {
	return encodeMsgDelete(&streamMsgDelete{Stream: stopTestStream, Seq: seq})
}

func stopTestPurge(req *JSApiStreamPurgeRequest) []byte {
	return encodeStreamPurge(&streamPurge{
		Client:  &ClientInfo{Account: globalAccountName},
		Stream:  stopTestStream,
		LastSeq: 10,
		Request: req,
	})
}

func stopWithShutdown(_ *testing.T, s *Server) {
	s.Shutdown()
	s.WaitForShutdown()
}

// stopWithJetStreamOff turns JetStream off while the server runs, as a full disk does, and stops the server later.
func stopWithJetStreamOff(t *testing.T, s *Server) {
	if err := s.ShutdownJetStream(); err != nil {
		t.Error(err)
	}
	stopWithShutdown(t, s)
}

func stopWithLameDuck(t *testing.T, s *Server) {
	s.opts.LameDuckDuration = time.Second
	s.opts.LameDuckGracePeriod = 500 * time.Millisecond
	// Without a client the server skips the grace period.
	nc, err := nats.Connect(s.ClientURL())
	if err != nil {
		t.Error(err)
		return
	}
	defer nc.Close()
	s.lameDuckMode()
}

// An entry that removes messages can reach a server after its stream is marked as closed, but before the final
// snapshot. The server must not count it as applied, or no restart repeats it and the messages stay on this server.
func TestJetStreamClusterStopWhileRemovingMsgs(t *testing.T) {
	big := bytes.Repeat([]byte("Z"), 5+int(fileStoreMsgSize("foo.0", nil, []byte("hello")))/2)
	now := time.Now().UnixNano()

	for _, test := range []struct {
		name   string
		tmpl   string
		leader bool
		stop   func(*testing.T, *Server)
		entry  []byte
		left   []uint64
	}{
		{"Delete", jsClusterTempl, false, stopWithShutdown, stopTestDelete(5), []uint64{1, 3, 4, 6, 7, 8, 9, 10}},
		{"DeleteSyncAlways", jsClusterSyncAlwaysTempl, false, stopWithShutdown, stopTestDelete(5), []uint64{1, 3, 4, 6, 7, 8, 9, 10}},
		{"DeleteOnLeader", jsClusterTempl, true, stopWithShutdown, stopTestDelete(5), []uint64{1, 3, 4, 6, 7, 8, 9, 10}},
		{"DeleteLameDuck", jsClusterTempl, false, stopWithLameDuck, stopTestDelete(5), []uint64{1, 3, 4, 6, 7, 8, 9, 10}},
		{"DeleteLameDuckOnLeader", jsClusterTempl, true, stopWithLameDuck, stopTestDelete(5), []uint64{1, 3, 4, 6, 7, 8, 9, 10}},
		{"DeleteJetStreamOff", jsClusterTempl, false, stopWithJetStreamOff, stopTestDelete(5), []uint64{1, 3, 4, 6, 7, 8, 9, 10}},
		{"Erase", jsClusterTempl, false, stopWithShutdown, stopTestErase(5), []uint64{1, 3, 4, 6, 7, 8, 9, 10}},
		{"Purge", jsClusterTempl, false, stopWithShutdown, stopTestPurge(nil), nil},
		{"PurgeSubject", jsClusterTempl, false, stopWithShutdown, stopTestPurge(&JSApiStreamPurgeRequest{Subject: "foo.1"}), []uint64{4, 6, 8, 10}},
		{"PurgeSequence", jsClusterTempl, false, stopWithShutdown, stopTestPurge(&JSApiStreamPurgeRequest{Sequence: 8}), []uint64{8, 9, 10}},
		{"MaxMsgsPerSubject", jsClusterTempl, false, stopWithShutdown, encodeStreamMsg("foo.1", _EMPTY_, nil, []byte("hello"), 10, now, false), []uint64{3, 4, 5, 6, 7, 8, 9, 10, 11}},
		{"MaxBytes", jsClusterTempl, false, stopWithShutdown, encodeStreamMsg("foo.2", _EMPTY_, nil, big, 10, now, false), []uint64{3, 4, 5, 6, 7, 8, 9, 10, 11}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := createJetStreamClusterWithTemplate(t, test.tmpl, "R3S", 3)
			defer c.shutdown()
			addStopTestStream(t, c)

			target := c.streamLeader(globalAccountName, stopTestStream)
			if !test.leader {
				target = c.randomNonStreamLeader(globalAccountName, stopTestStream)
			}
			closeWhileApplying(t, c, target, func(n RaftNode, term uint64) {
				// Proposed together, these are one entry of the log. The monitor blocks in the first.
				require_NoError(t, n.ProposeMulti(term, []*Entry{
					newEntry(EntryNormal, stopTestErase(2)),
					newEntry(EntryNormal, test.entry),
				}))
			}, func() { test.stop(t, target) })
			c.waitOnStreamLeader(globalAccountName, stopTestStream)
			checkStopTestMsgs(t, c, test.left)

			target = c.restartServer(target)
			c.waitOnStreamLeader(globalAccountName, stopTestStream)
			c.waitOnStreamCurrent(target, globalAccountName, stopTestStream)
			checkStopTestMsgs(t, c, test.left)
		})
	}
}

// A stream that closes for another reason than a stop has no later start that repeats the entry.
func TestJetStreamClusterStreamClosesWhileRemovingMsgs(t *testing.T) {
	propose := func(n RaftNode, term uint64) {
		require_NoError(t, n.ProposeMulti(term, []*Entry{
			newEntry(EntryNormal, stopTestErase(2)),
			newEntry(EntryNormal, stopTestDelete(5)),
		}))
	}

	t.Run("StreamDeleted", func(t *testing.T) {
		c := createJetStreamClusterExplicit(t, "R3S", 3)
		defer c.shutdown()
		addStopTestStream(t, c)
		target := c.randomNonStreamLeader(globalAccountName, stopTestStream)
		dir := filepath.Join(target.StoreDir(), globalAccountName, streamsDir, stopTestStream)
		_, err := os.Stat(dir)
		require_NoError(t, err)

		nc, js := jsClientConnect(t, c.streamLeader(globalAccountName, stopTestStream))
		defer nc.Close()
		closeWhileApplying(t, c, target, propose, func() {
			if err := js.DeleteStream(stopTestStream); err != nil {
				t.Error(err)
			}
		})
		checkFor(t, 5*time.Second, 50*time.Millisecond, func() error {
			if _, err := os.Stat(dir); !os.IsNotExist(err) {
				return fmt.Errorf("the stream's directory is still there: %v", err)
			}
			return nil
		})
		addStopTestStream(t, c)
	})

	t.Run("ReplicaRemoved", func(t *testing.T) {
		c := createJetStreamClusterExplicit(t, "R3S", 3)
		defer c.shutdown()
		addStopTestStream(t, c)
		target := c.randomNonStreamLeader(globalAccountName, stopTestStream)
		mset, err := target.globalAccount().lookupStream(stopTestStream)
		require_NoError(t, err)

		closeWhileApplying(t, c, target, propose, func() {
			if err := mset.stop(true, false); err != nil {
				t.Error(err)
			}
		})
		_, err = target.globalAccount().lookupStream(stopTestStream)
		require_Error(t, err)
	})
}

// Only a stop leaves the refused entry unapplied. The client gets the same answer in both cases.
func TestJetStreamClusterRemoveMsgsFromClosedStream(t *testing.T) {
	c := createJetStreamClusterExplicit(t, "R3S", 3)
	defer c.shutdown()
	addStopTestStream(t, c)

	sl := c.streamLeader(globalAccountName, stopTestStream)
	mset, err := sl.globalAccount().lookupStream(stopTestStream)
	require_NoError(t, err)
	// The server sends the answer in the system account, where the reply subject of a request leads back to the client.
	nc, err := nats.Connect(sl.ClientURL(), nats.UserInfo("admin", "s3cr3t!"))
	require_NoError(t, err)
	defer nc.Close()
	js := sl.getJetStream()
	setShuttingDown := func(v bool) {
		js.mu.Lock()
		js.shuttingDown = v
		js.mu.Unlock()
	}

	for _, stopping := range []bool{false, true} {
		for _, op := range []string{"Delete", "Purge"} {
			t.Run(fmt.Sprintf("%s/Stopping=%v", op, stopping), func(t *testing.T) {
				sub, err := nc.SubscribeSync(nats.NewInbox())
				require_NoError(t, err)
				require_NoError(t, nc.Flush())

				ci := &ClientInfo{Account: globalAccountName}
				entry := encodeMsgDelete(&streamMsgDelete{Client: ci, Stream: stopTestStream, Seq: 5, NoErase: true, Reply: sub.Subject})
				if op == "Purge" {
					entry = encodeStreamPurge(&streamPurge{Client: ci, Stream: stopTestStream, LastSeq: 10, Reply: sub.Subject})
				}
				ce := newCommittedEntry(1, []*Entry{newEntry(EntryNormal, entry)})

				setShuttingDown(stopping)
				mset.closed.Store(true)
				_, err = js.applyStreamEntries(mset, mset.raftNode(), ce, false, &batchApply{})
				mset.closed.Store(false)
				setShuttingDown(false)

				if stopping && err != errStreamClosed {
					t.Errorf("The refused entry counts as applied: got error %v", err)
				} else if !stopping && err != nil {
					t.Errorf("Expected no error, got %v", err)
				}
				msg, err := sub.NextMsg(2 * time.Second)
				require_NoError(t, err)
				var resp struct {
					Success bool      `json:"success"`
					Error   *ApiError `json:"error"`
				}
				require_NoError(t, json.Unmarshal(msg.Data, &resp))
				require_False(t, resp.Success)
				require_True(t, resp.Error != nil)
			})
		}
	}
	checkStopTestMsgs(t, c, []uint64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10})
}
