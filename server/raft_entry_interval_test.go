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

package server

import (
	crand "crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

// entryIntervalRig is a cluster of three with sync_interval: always and one replicated file stream.
type entryIntervalRig struct {
	t     *testing.T
	c     *cluster
	nc    *nats.Conn
	inbox string
	acks  *nats.Subscription
}

func newEntryIntervalRig(t *testing.T, interval time.Duration) *entryIntervalRig {
	t.Helper()
	prev := streamEntryInterval
	streamEntryInterval = interval
	t.Cleanup(func() { streamEntryInterval = prev })

	c := createJetStreamClusterWithTemplate(t, jsClusterSyncAlwaysTempl, "R3S", 3)
	t.Cleanup(c.shutdown)
	nc, js := jsClientConnect(t, c.randomServer())
	t.Cleanup(nc.Close)
	_, err := js.AddStream(&nats.StreamConfig{Name: "TEST", Subjects: []string{"foo"}, Replicas: 3})
	require_NoError(t, err)
	c.waitOnStreamLeader(globalAccountName, "TEST")

	r := &entryIntervalRig{t: t, c: c, nc: nc, inbox: nats.NewInbox()}
	r.acks, err = nc.SubscribeSync(r.inbox + ".*")
	require_NoError(t, err)
	require_NoError(t, r.acks.SetPendingLimits(-1, -1))
	return r
}

func (r *entryIntervalRig) raft(s *Server) *raft {
	r.t.Helper()
	mset, err := s.globalAccount().lookupStream("TEST")
	require_NoError(r.t, err)
	return mset.raftNode().(*raft)
}

func (r *entryIntervalRig) leader() *raft {
	r.t.Helper()
	s := r.c.streamLeader(globalAccountName, "TEST")
	require_True(r.t, s != nil)
	return r.raft(s)
}

// send publishes one message, whose answer carries the id.
func (r *entryIntervalRig) send(id int, data []byte) {
	r.t.Helper()
	require_NoError(r.t, r.nc.PublishRequest("foo", fmt.Sprintf("%s.%d", r.inbox, id), data))
}

// ack returns the next answer: its id and the sequence, which is zero if the message was refused.
// The id is -1 if no leader was there to answer.
func (r *entryIntervalRig) ack(wait time.Duration) (id int, seq uint64, err error) {
	m, err := r.acks.NextMsg(wait)
	if errors.Is(err, nats.ErrNoResponders) {
		return -1, 0, nil
	} else if err != nil {
		return 0, 0, err
	}
	id, err = strconv.Atoi(m.Subject[strings.LastIndexByte(m.Subject, '.')+1:])
	require_NoError(r.t, err)
	var pa JSPubAckResponse
	if len(m.Data) == 0 || json.Unmarshal(m.Data, &pa) != nil || pa.Error != nil || pa.PubAck == nil {
		return id, 0, nil
	}
	return id, pa.Sequence, nil
}

// mustAck waits for the answers of n messages and fails if one is refused.
func (r *entryIntervalRig) mustAck(n int, wait time.Duration) {
	r.t.Helper()
	deadline := time.Now().Add(wait)
	for i := range n {
		id, seq, err := r.ack(max(time.Until(deadline), time.Millisecond))
		if err != nil {
			r.t.Fatalf("Expected %d answers within %v, got %d", n, wait, i)
		}
		if seq == 0 {
			r.t.Fatalf("Message %d was refused", id)
		}
	}
}

// stored returns the messages in the stream, once all three servers hold the same ones.
func (r *entryIntervalRig) stored() (msgs []string) {
	r.t.Helper()
	checkFor(r.t, 20*time.Second, 100*time.Millisecond, func() error {
		msgs = nil
		for i, s := range r.c.servers {
			mset, err := s.globalAccount().lookupStream("TEST")
			if err != nil {
				return err
			}
			state := mset.state()
			var got []string
			for seq := uint64(1); seq <= state.LastSeq; seq++ {
				sm, err := mset.store.LoadMsg(seq, nil)
				if err != nil {
					return err
				}
				got = append(got, string(sm.msg))
			}
			if i > 0 && strings.Join(got, ",") != strings.Join(msgs, ",") {
				return fmt.Errorf("%v holds %d messages, not the %d of the first server", s, len(got), len(msgs))
			}
			msgs = got
		}
		return nil
	})
	return msgs
}

// Single proposals at 700 a second make at most 100 log entries a second, and each is applied, in order.
func TestNRGEntryIntervalGroupsSingleProposals(t *testing.T) {
	const rate, total = 700, 2100
	r := newEntryIntervalRig(t, 10*time.Millisecond)
	n := r.leader()

	first, _, _ := n.Progress()
	begin := time.Now()
	for i := range total {
		time.Sleep(time.Until(begin.Add(time.Duration(i) * time.Second / rate)))
		r.send(i, []byte(strconv.Itoa(i)))
	}
	r.mustAck(total, 10*time.Second)
	took := time.Since(begin)
	last, _, _ := n.Progress()

	entries, most := last-first, uint64(took/(10*time.Millisecond))+1
	t.Logf("%d messages in %v made %d log entries, %.0f a second", total, took, entries, float64(entries)/took.Seconds())
	if entries > most {
		t.Errorf("Expected at most %d log entries in %v, got %d", most, took, entries)
	}
	msgs := r.stored()
	require_Len(t, len(msgs), total)
	for i, m := range msgs {
		require_Equal(t, m, strconv.Itoa(i))
	}
}

// A proposal that comes later than the interval after the last entry doesn't wait.
func TestNRGEntryIntervalSendsAtOnceAfterPause(t *testing.T) {
	// A busy machine can need a second for an answer.
	const interval = 4 * time.Second
	r := newEntryIntervalRig(t, interval)
	for i := range 3 {
		begin := time.Now()
		r.send(i, []byte("x"))
		r.mustAck(1, interval/2)
		t.Logf("Answered after %v", time.Since(begin))
		time.Sleep(interval + 100*time.Millisecond)
	}
}

// A full batch or a change of peers ends the wait. What waited goes with it.
func TestNRGEntryIntervalEndsEarly(t *testing.T) {
	const interval = 20 * time.Second
	big := make([]byte, 70*1024)
	_, err := crand.Read(big)
	require_NoError(t, err)

	for _, test := range []struct {
		name    string
		trigger func(r *entryIntervalRig, n *raft) (sent int)
	}{
		{"Entries", func(r *entryIntervalRig, _ *raft) int {
			// Without a reply subject these stay far below the byte limit. The last one makes the batch full.
			for range maxBatchEntries - 2 {
				require_NoError(r.t, r.nc.Publish("foo", []byte("x")))
			}
			r.send(0, []byte("x"))
			return 1
		}},
		{"Bytes", func(r *entryIntervalRig, _ *raft) int {
			for i := range 4 {
				r.send(i, big)
			}
			return 4
		}},
		{"PeerChange", func(r *entryIntervalRig, n *raft) int {
			require_NoError(r.t, n.ProposeAddPeer("NEWPEER1"))
			return 0
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			r := newEntryIntervalRig(t, interval)
			n := r.leader()

			// The first proposal of a leader goes at once, the next one waits.
			r.send(0, []byte("first"))
			r.mustAck(1, interval/2)
			index, _, _ := n.Progress()
			r.send(0, []byte("waits"))
			if _, _, err := r.ack(300 * time.Millisecond); err == nil {
				t.Fatal("Expected the second message to wait")
			}
			now, _, _ := n.Progress()
			require_Equal(t, now, index)
			// It isn't in the log, so the log isn't drained.
			drained, err := n.LogDrained(n.Term())
			require_NoError(t, err)
			require_False(t, drained)

			r.mustAck(1+test.trigger(r, n), interval/2)
			msgs := r.stored()
			require_Equal(t, msgs[0], "first")
			require_Equal(t, msgs[1], "waits")
		})
	}
}

// The lead ends while a proposal waits, and the same server leads again. The proposal is dropped like one
// in the queue, and the next one is stored.
func TestNRGEntryIntervalSameServerLeadsAgain(t *testing.T) {
	const interval = 20 * time.Second
	for _, test := range []struct {
		name string
		late bool
	}{
		{"NoneInFlight", false},
		{"OneInFlight", true},
	} {
		t.Run(test.name, func(t *testing.T) {
			r := newEntryIntervalRig(t, interval)
			n := r.leader()
			for _, s := range r.c.servers {
				if o := r.raft(s); o != n {
					o.SetObserver(true)
				}
			}
			r.send(0, []byte("first"))
			r.mustAck(1, interval/2)
			r.send(1, []byte("waits"))
			checkFor(t, 5*time.Second, 5*time.Millisecond, func() error {
				if drained, err := n.LogDrained(n.Term()); err != nil || drained {
					return fmt.Errorf("the second message doesn't wait yet (%v)", err)
				}
				return nil
			})

			n.Lock()
			term := n.term
			n.stepdownLocked(noLeader)
			if test.late {
				// handleForwardedProposal and the membership proposals check the state under the lock but push
				// without it, so one can come after the step down has drained the queue.
				n.prop.push(newProposedEntry(newEntry(EntryNormal, []byte("late")), _EMPTY_, term))
			}
			n.Unlock()

			require_NoError(t, n.CampaignImmediately())
			checkFor(t, 10*time.Second, 10*time.Millisecond, func() error {
				if n.State() != Leader || n.Term() == term {
					return fmt.Errorf("not leader again")
				}
				return nil
			})
			r.c.waitOnStreamLeader(globalAccountName, "TEST")
			require_True(t, r.leader() == n)

			r.send(2, []byte("second"))
			id, seq, err := r.ack(interval / 2)
			if err != nil {
				t.Fatalf("The message to the new lead got no answer (%v), %d wait in the queue", err, n.prop.len())
			}
			require_Equal(t, id, 2)
			require_Equal(t, seq, 2)
			require_Equal(t, strings.Join(r.stored(), ","), "first,second")
			checkFor(t, 5*time.Second, 10*time.Millisecond, func() error {
				if drained, err := n.LogDrained(n.Term()); err != nil || !drained {
					return fmt.Errorf("log not drained (%v)", err)
				}
				return nil
			})
		})
	}
}

// Leaders step down under 700 single proposals a second. Each message is stored once or not at all,
// and one with an answer is stored under the sequence of the answer.
func TestNRGEntryIntervalStepDownUnderLoad(t *testing.T) {
	const rate, total, stepDowns = 700, 4200, 5
	r := newEntryIntervalRig(t, 10*time.Millisecond)

	begin := time.Now()
	for i := range total {
		time.Sleep(time.Until(begin.Add(time.Duration(i) * time.Second / rate)))
		r.send(i, []byte(strconv.Itoa(i)))
		if i%rate == rate/2 && i/rate < stepDowns {
			if s := r.c.streamLeader(globalAccountName, "TEST"); s != nil {
				require_NoError(t, s.JetStreamStepdownStream(globalAccountName, "TEST"))
			}
		}
	}
	acks := make(map[int]uint64)
	refused := 0
	for {
		id, seq, err := r.ack(3 * time.Second)
		if err != nil {
			break
		}
		if seq == 0 {
			refused++
			continue
		}
		if prev, ok := acks[id]; ok {
			t.Fatalf("Message %d has two answers, sequences %d and %d", id, prev, seq)
		}
		acks[id] = seq
	}

	msgs := r.stored()
	at := make(map[string]uint64, len(msgs))
	for i, m := range msgs {
		if prev, ok := at[m]; ok {
			t.Fatalf("Message %s is stored twice, at %d and %d", m, prev, i+1)
		}
		at[m] = uint64(i + 1)
	}
	for id, seq := range acks {
		if at[strconv.Itoa(id)] != seq {
			t.Fatalf("Message %d has the answer %d but is stored at %d", id, seq, at[strconv.Itoa(id)])
		}
	}
	t.Logf("STEPDOWN sent=%d answered=%d refused=%d stored=%d stored_unanswered=%d no_answer=%d",
		total, len(acks), refused, len(msgs), len(msgs)-len(acks), total-len(acks)-refused)
	require_True(t, len(acks) > 0)

	// And the stream still takes messages. One that meets a change of the leader can stay without an answer, so its
	// sender asks again.
	tries := 0
	checkFor(t, 30*time.Second, 100*time.Millisecond, func() error {
		tries++
		r.send(total+tries, []byte("last"))
		if _, seq, err := r.ack(5 * time.Second); err != nil || seq == 0 {
			return fmt.Errorf("the stream takes no message after %d tries (%v)", tries, err)
		}
		return nil
	})
	t.Logf("LAST sent %d times", tries)
}
