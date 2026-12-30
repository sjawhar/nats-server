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

//go:build !skip_js_tests && !skip_js_consumer_tests

package server

import (
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/nats-io/nats-server/v2/server/gsl"
)

// Each block holds two messages. A search with no time left still reads a second block, and then says where it is.
func TestJetStreamConsumerSearchPausesBetweenBlocks(t *testing.T) {
	list := gsl.NewSimpleSublist()
	for _, filter := range []string{"want.1", "want.2"} {
		require_NoError(t, list.Insert(filter, struct{}{}))
	}
	for _, test := range []struct {
		name string
		load func(fs *fileStore, start uint64, maxTime time.Duration) (*StoreMsg, uint64, error)
	}{
		{"Literal", func(fs *fileStore, start uint64, maxTime time.Duration) (*StoreMsg, uint64, error) {
			return fs.loadNextMsg("want.1", false, start, nil, maxTime)
		}},
		{"Wildcard", func(fs *fileStore, start uint64, maxTime time.Duration) (*StoreMsg, uint64, error) {
			return fs.loadNextMsg("want.*", true, start, nil, maxTime)
		}},
		{"Multi", func(fs *fileStore, start uint64, maxTime time.Duration) (*StoreMsg, uint64, error) {
			return fs.loadNextMsgMulti(list, start, nil, maxTime)
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			fs, err := newFileStore(
				FileStoreConfig{StoreDir: t.TempDir()},
				StreamConfig{Name: "zzz", Subjects: []string{"want.*", "other"}, Storage: FileStorage})
			require_NoError(t, err)
			defer fs.Stop()
			for seq := 1; seq <= 20; seq++ {
				subj := "other"
				if seq == 1 || seq == 17 {
					subj = "want.1"
				}
				_, _, err = fs.StoreMsg(subj, nil, nil, 0)
				require_NoError(t, err)
				if seq%2 == 0 {
					fs.mu.Lock()
					_, err = fs.newMsgBlockForWrite()
					fs.mu.Unlock()
					require_NoError(t, err)
				}
			}

			sm, seq, err := test.load(fs, 2, 0)
			require_NoError(t, err)
			require_Equal(t, sm.seq, 17)
			require_Equal(t, seq, 17)

			for _, part := range []struct{ start, end uint64 }{{2, 4}, {5, 8}} {
				sm, seq, err = test.load(fs, part.start, time.Nanosecond)
				require_Error(t, err, errSearchPaused)
				require_True(t, sm == nil)
				require_Equal(t, seq, part.end)
			}
			// The next two blocks go away before the search goes on.
			for seq := uint64(9); seq <= 12; seq++ {
				_, err = fs.RemoveMsg(seq)
				require_NoError(t, err)
			}
			_, seq, err = test.load(fs, 9, time.Nanosecond)
			require_Error(t, err, errSearchPaused)
			require_Equal(t, seq, 16)
			sm, seq, err = test.load(fs, 17, time.Nanosecond)
			require_NoError(t, err)
			require_Equal(t, sm.seq, 17)
			require_Equal(t, seq, 17)
			_, seq, err = test.load(fs, 18, time.Nanosecond)
			require_Error(t, err, ErrStoreEOF)
			require_Equal(t, seq, 20)
		})
	}
}

// holdSearch adds a consumer of foo from sequence 7 on, and has it search for 13. It returns while the search waits for
// the block before that one, which is locked for reading. The search has to pause after it.
func holdSearch(t *testing.T, s *Server, cfg *ConsumerConfig, ask func()) (*consumer, *msgBlock) {
	t.Helper()
	mset, blks := addStreamInBlocks(t, s)
	for _, seq := range []uint64{7, 9, 10, 12} {
		_, err := mset.removeMsg(seq)
		require_NoError(t, err)
	}
	cfg.Durable, cfg.FilterSubject = "C", "foo"
	cfg.DeliverPolicy, cfg.OptStartSeq = DeliverByStartSequence, 7
	o, err := mset.addConsumer(cfg)
	require_NoError(t, err)
	// No request created it, so nobody has taken its first info. An update would be answered with it.
	o.clearInitialInfo()

	// The time counts from the second block on.
	blks[3].mu.RLock()
	ask()
	waitForBlockWaiter(t, blks[3])
	time.Sleep(200 * time.Millisecond)
	return o, blks[3]
}

// pauseSearch is holdSearch, but returns while the search pauses, with the consumer locked.
func pauseSearch(t *testing.T, s *Server, cfg *ConsumerConfig, ask func()) *consumer {
	t.Helper()
	o, mb := holdSearch(t, s, cfg, ask)
	go func() {
		// We wait for the lock by then, and so get it before the search takes it again.
		time.Sleep(100 * time.Millisecond)
		mb.mu.RUnlock()
	}()
	o.mu.Lock()
	if sseq := o.sseq; sseq != 13 {
		o.mu.Unlock()
		t.Fatalf("the search gave the lock back at %d instead of 13", sseq)
	}
	return o
}

func requireFound(t *testing.T, sub *nats.Subscription, seq uint64) {
	t.Helper()
	msg, err := sub.NextMsg(5 * time.Second)
	require_NoError(t, err)
	if msg.Reply == _EMPTY_ {
		t.Fatalf("a request got the status %v in the middle of the search", msg.Header)
	}
	sseq, _, _, _, _ := ackReplyInfo(msg.Reply)
	require_Equal(t, sseq, seq)
}

func TestJetStreamConsumerSearchEndsWithTheLead(t *testing.T) {
	s := RunBasicJetStreamServer(t)
	defer s.Shutdown()
	nc := clientConnectToServer(t, s)
	defer nc.Close()
	var sub *nats.Subscription
	o := pauseSearch(t, s, &ConsumerConfig{DeliverSubject: "to", AckPolicy: AckNone}, func() {
		sub = natsSubSync(t, nc, "to")
		require_NoError(t, nc.Flush())
	})
	// The search wants to go on now, and waits for the lock.
	time.Sleep(100 * time.Millisecond)
	// This is how setLeader takes the lead away.
	close(o.qch)
	o.qch = nil
	o.mu.Unlock()
	if msg, err := sub.NextMsg(500 * time.Millisecond); err != nats.ErrTimeout {
		t.Fatalf("got %+v and %v without the lead", msg, err)
	}
}

func TestJetStreamConsumerSearchPauseIsNotTheEnd(t *testing.T) {
	s := RunBasicJetStreamServer(t)
	defer s.Shutdown()
	nc := clientConnectToServer(t, s)
	defer nc.Close()
	inbox := nats.NewInbox()
	sub := natsSubSync(t, nc, inbox)
	o := pauseSearch(t, s, &ConsumerConfig{AckPolicy: AckExplicit}, func() {
		require_NoError(t, nc.PublishRequest("$JS.API.CONSUMER.MSG.NEXT.TEST.C", inbox, []byte(`{"batch":1,"no_wait":true}`)))
	})
	o.mu.Unlock()
	requireFound(t, sub, 13)
}

func TestJetStreamConsumerSearchPauseAndInactivityCheck(t *testing.T) {
	s := RunBasicJetStreamServer(t)
	defer s.Shutdown()
	nc := clientConnectToServer(t, s)
	defer nc.Close()
	inbox := nats.NewInbox()
	sub := natsSubSync(t, nc, inbox)
	_, mb := holdSearch(t, s, &ConsumerConfig{AckPolicy: AckExplicit, InactiveThreshold: time.Second}, func() {
		require_NoError(t, nc.PublishRequest("$JS.API.CONSUMER.MSG.NEXT.TEST.C", inbox, []byte(`{"batch":1,"no_wait":true}`)))
	})
	// The check is due within two seconds. It waits for the lock then, and so gets it as soon as the search pauses.
	time.Sleep(2500 * time.Millisecond)
	mb.mu.RUnlock()
	requireFound(t, sub, 13)
}

// Filters that are added during a pause count from the position of the search on. A restart keeps to that.
func TestJetStreamConsumerSearchPositionAfterRestart(t *testing.T) {
	for _, test := range []struct {
		name string
		acks AckPolicy
	}{
		{"Explicit", AckExplicit},
		{"None", AckNone},
	} {
		t.Run(test.name, func(t *testing.T) {
			s := RunBasicJetStreamServer(t)
			defer func() { s.Shutdown() }()
			nc, js := jsClientConnect(t, s)
			defer func() { nc.Close() }()
			next := []byte(`{"batch":1}`)
			inbox := nats.NewInbox()
			sub := natsSubSync(t, nc, inbox)
			o := pauseSearch(t, s, &ConsumerConfig{AckPolicy: test.acks}, func() {
				require_NoError(t, nc.PublishRequest("$JS.API.CONSUMER.MSG.NEXT.TEST.C", inbox, next))
			})
			// So that message 13 is not delivered before the restart.
			require_NoError(t, sub.Unsubscribe())
			require_NoError(t, nc.Flush())
			o.mu.Unlock()

			_, err := js.UpdateConsumer("TEST", &nats.ConsumerConfig{
				Durable:        "C",
				DeliverPolicy:  nats.DeliverByStartSequencePolicy,
				OptStartSeq:    7,
				AckPolicy:      nats.AckPolicy(test.acks),
				FilterSubjects: []string{"foo", "bar"},
			})
			require_NoError(t, err)
			type standing struct{ delivered, floor, pending uint64 }
			stand := func() standing {
				t.Helper()
				info, err := js.ConsumerInfo("TEST", "C")
				require_NoError(t, err)
				return standing{info.Delivered.Stream, info.AckFloor.Stream, info.NumPending}
			}
			before := stand()
			require_Equal(t, before.pending, 12)

			dir := s.JetStreamConfig().StoreDir
			nc.Close()
			s.Shutdown()
			s = RunJetStreamServerOnPort(-1, dir)
			nc, js = jsClientConnect(t, s)
			if after := stand(); after != before {
				t.Fatalf("the consumer stood at %+v before the restart, and stands at %+v now", before, after)
			}
			sub = natsSubSync(t, nc, inbox)
			require_NoError(t, nc.PublishRequest("$JS.API.CONSUMER.MSG.NEXT.TEST.C", inbox, next))
			requireFound(t, sub, 13)
		})
	}
}
