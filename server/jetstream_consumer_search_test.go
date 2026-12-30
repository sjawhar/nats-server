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
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

const (
	gapEarly = 5                       // The first messages of the stream are ones of want.
	gapMsgs  = 1200                    // Then come others, two in each block,
	gapLate  = gapEarly + gapMsgs      // and after this one five of want again.
	gapLast  = gapLate + 5             // The last message.
	gapMark1 = gapEarly + 10           // Within the gap are two of mark, one near its start
	gapMark2 = gapEarly + gapMsgs*4/5  // and one near its end.
	gapRead  = 10 * time.Millisecond   // Each access to the disk takes about this long, and each block needs two.
	gapLimit = 1000 * time.Millisecond // No request may take longer beside a search.
)

// gapStream is a stream TEST with a long gap between messages of want. A search through the gap takes more than
// ten seconds, since its blocks are not in memory and the disk is slow.
type gapStream struct {
	c       *cluster // Is nil with a single server.
	servers []*Server
	nc      *nats.Conn
	cfg     ConsumerConfig // Of the consumer C.
}

func newGapStream(t *testing.T, replicas int, filters ...string) *gapStream {
	t.Helper()
	return newGapStreamWithAcks(t, replicas, AckExplicit, filters...)
}

func newGapStreamWithAcks(t *testing.T, replicas int, acks AckPolicy, filters ...string) *gapStream {
	t.Helper()
	g := &gapStream{cfg: ConsumerConfig{
		Name:           "C",
		Durable:        "C",
		FilterSubjects: filters,
		AckPolicy:      acks,
		AckWait:        5 * time.Minute,
	}}
	if replicas > 1 {
		g.c = createJetStreamClusterExplicit(t, "R3S", replicas)
		t.Cleanup(g.c.shutdown)
		g.servers = g.c.servers
	} else {
		s := RunBasicJetStreamServer(t)
		t.Cleanup(s.Shutdown)
		g.servers = []*Server{s}
	}
	nc, js := jsClientConnect(t, g.servers[0])
	t.Cleanup(nc.Close)
	g.nc = nc

	// What a server makes for the stream takes this one for its disk. All else keeps the usual one.
	disks, usual := make([]*diskIOSemaphore, len(g.servers)), make([]*diskIOSemaphore, len(g.servers))
	for i, s := range g.servers {
		disks[i], usual[i] = newDiskIOSemaphore(minConcurrentIOs), s.dios
		s.dios = disks[i]
	}
	_, err := js.AddStream(&nats.StreamConfig{Name: "TEST", Subjects: []string{"want.*", "mark", "other"}, Replicas: replicas})
	require_NoError(t, err)

	var stores []*fileStore
	for _, s := range g.servers {
		checkFor(t, 10*time.Second, 10*time.Millisecond, func() error {
			mset, err := s.globalAccount().lookupStream("TEST")
			if err != nil {
				return err
			}
			stores = append(stores, mset.store.(*fileStore))
			return nil
		})
	}
	for i, fs := range stores {
		g.servers[i].dios = usual[i]
		require_True(t, fs.dios == disks[i])
		fs.mu.Lock()
		fs.fcfg.BlockSize = 1000
		fs.mu.Unlock()
	}

	data := make([]byte, 400)
	for seq := 1; seq <= gapLast; seq++ {
		subj := "other"
		switch {
		case seq <= gapEarly:
			subj = fmt.Sprintf("want.%d", seq)
		case seq > gapLate:
			subj = fmt.Sprintf("want.%d", seq-gapMsgs)
		case seq == gapMark1 || seq == gapMark2:
			subj = "mark"
		}
		_, err := js.PublishAsync(subj, data)
		require_NoError(t, err)
	}
	select {
	case <-js.PublishAsyncComplete():
	case <-time.After(30 * time.Second):
		t.Fatal("the messages were not stored")
	}
	for _, fs := range stores {
		checkFor(t, 10*time.Second, 10*time.Millisecond, func() error {
			if state := fs.State(); state.LastSeq != gapLast || state.Msgs != gapLast {
				return fmt.Errorf("a replica has %+v", state)
			}
			return nil
		})
		require_NoError(t, fs.FlushAllPending())
		fs.mu.RLock()
		blks := slices.Clone(fs.blks)
		fs.mu.RUnlock()
		require_LessThan(t, gapMsgs/3, len(blks))
		for _, mb := range blks[:len(blks)-1] {
			mb.mu.Lock()
			mb.fss = nil
			mb.clearCacheAndOffset()
			mb.mu.Unlock()
		}
	}

	quit := make(chan struct{})
	t.Cleanup(func() { close(quit) })
	for _, disk := range disks {
		// One access at a time.
		for range disk.cap() - 1 {
			disk.acquire()
		}
		go func() {
			for {
				select {
				case <-quit:
					return
				case <-disk.ch:
					time.Sleep(gapRead)
					disk.release()
				}
			}
		}()
	}

	g.request(t, "$JS.API.CONSUMER.CREATE.TEST.C", g.createRequest())
	if g.c != nil {
		g.c.waitOnConsumerLeader(globalAccountName, "TEST", "C")
	}
	t.Cleanup(func() {
		if t.Failed() {
			g.logState(t)
		}
	})
	return g
}

// logState logs where the consumer stands on each server, and what its goroutines do.
func (g *gapStream) logState(t *testing.T) {
	t.Helper()
	for _, s := range g.servers {
		mset, err := s.globalAccount().lookupStream("TEST")
		if err != nil {
			t.Logf("%s: %v", s.Name(), err)
			continue
		}
		o := mset.lookupConsumer("C")
		if o == nil {
			t.Logf("%s: no consumer", s.Name())
			continue
		}
		state := "the consumer's lock stays taken"
		for range 100 {
			if o.mu.TryRLock() {
				state = fmt.Sprintf("leader %v, loop %v, next message %d, delivered %d, pull requests %d, resets %d, waiting for acks %d, pending %d",
					o.isLeader(), o.qch != nil, o.sseq, o.dseq-1, o.waiting.len(), len(o.rsm), len(o.pending), o.npc)
				o.mu.RUnlock()
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Logf("%s: %s", s.Name(), state)
	}
	buf := make([]byte, 8<<20)
	for _, stack := range strings.Split(string(buf[:runtime.Stack(buf, true)]), "\n\n") {
		for _, name := range []string{"loopAndGatherMsgs", "loopAndForwardProposals", "monitorConsumer"} {
			if strings.Contains(stack, name) {
				t.Log(stack)
				break
			}
		}
	}
}

func (g *gapStream) createRequest() *CreateConsumerRequest {
	return &CreateConsumerRequest{Stream: "TEST", Config: g.cfg}
}

func (g *gapStream) leader(t *testing.T) *Server {
	t.Helper()
	if g.c == nil {
		return g.servers[0]
	}
	s := g.c.consumerLeader(globalAccountName, "TEST", "C")
	require_NotNil(t, s)
	return s
}

func (g *gapStream) consumer(t *testing.T, s *Server) *consumer {
	t.Helper()
	mset, err := s.globalAccount().lookupStream("TEST")
	require_NoError(t, err)
	o := mset.lookupConsumer("C")
	require_NotNil(t, o)
	return o
}

// position tells which message the consumer on this server looks at next.
func (g *gapStream) position(t *testing.T, s *Server) uint64 {
	t.Helper()
	o := g.consumer(t, s)
	o.mu.RLock()
	defer o.mu.RUnlock()
	return o.sseq
}

// moveLead has this server lead the consumer, and returns once it does.
func (g *gapStream) moveLead(t *testing.T, s *Server) {
	t.Helper()
	g.c.stepDownConsumerLeader(g.nc, globalAccountName, "TEST", "C", s)
	o := g.consumer(t, s)
	checkFor(t, 20*time.Second, 10*time.Millisecond, func() error {
		o.mu.RLock()
		defer o.mu.RUnlock()
		if o.qch == nil {
			return errors.New("the new leader has not started")
		}
		return nil
	})
}

// send sends a request on a connection of its own, and returns how long the answer took.
func (g *gapStream) send(t *testing.T, subject string, req, resp any) time.Duration {
	t.Helper()
	var data []byte
	if req != nil {
		var err error
		data, err = json.Marshal(req)
		require_NoError(t, err)
	}
	nc := clientConnectToServer(t, g.servers[0])
	defer nc.Close()
	start := time.Now()
	msg, err := nc.Request(subject, data, 30*time.Second)
	took := time.Since(start)
	require_NoError(t, err)
	require_NoError(t, json.Unmarshal(msg.Data, resp))
	return took
}

func (g *gapStream) request(t *testing.T, subject string, req any) (*ConsumerInfo, time.Duration) {
	t.Helper()
	var resp JSApiConsumerInfoResponse
	took := g.send(t, subject, req, &resp)
	require_NoError(t, resp.ToError())
	require_NotNil(t, resp.ConsumerInfo)
	return resp.ConsumerInfo, took
}

func (g *gapStream) requestInTime(t *testing.T, what, subject string, req any) *ConsumerInfo {
	t.Helper()
	info, took := g.request(t, subject, req)
	if took > gapLimit {
		t.Fatalf("%s took %v", what, took)
	}
	return info
}

// pull asks for messages of the consumer on its leader.
func (g *gapStream) pull(t *testing.T, batch int) *nats.Subscription {
	t.Helper()
	nc := clientConnectToServer(t, g.leader(t))
	t.Cleanup(nc.Close)
	inbox := nats.NewInbox()
	sub, err := nc.SubscribeSync(inbox)
	require_NoError(t, err)
	req := fmt.Appendf(nil, `{"batch":%d,"expires":600000000000}`, batch)
	require_NoError(t, nc.PublishRequest("$JS.API.CONSUMER.MSG.NEXT.TEST.C", inbox, req))
	return sub
}

// searched tells whether a search on this server has read the block of this message.
func (g *gapStream) searched(t *testing.T, s *Server, seq uint64) bool {
	t.Helper()
	mset, err := s.globalAccount().lookupStream("TEST")
	require_NoError(t, err)
	fs := mset.store.(*fileStore)
	fs.mu.RLock()
	_, mb := fs.selectMsgBlockWithIndex(seq)
	fs.mu.RUnlock()
	require_NotNil(t, mb)
	mb.mu.RLock()
	defer mb.mu.RUnlock()
	return mb.fss != nil
}

// waitForSearch waits until the search is past the first mark. It does not ask the consumer, which may be locked.
func (g *gapStream) waitForSearch(t *testing.T) {
	t.Helper()
	s := g.leader(t)
	checkFor(t, 10*time.Second, time.Millisecond, func() error {
		if !g.searched(t, s, gapMark1+5) {
			return errors.New("the search has not begun")
		}
		return nil
	})
	g.requireSearching(t)
}

func (g *gapStream) requireSearching(t *testing.T) {
	t.Helper()
	if g.searched(t, g.leader(t), gapLate-10) {
		t.Fatal("the search was over too early for this test")
	}
}

// waitForSearchPast waits until the leader is past this message. How long that takes depends on the machine, so there
// is no limit for it as long as the search goes on.
func (g *gapStream) waitForSearchPast(t *testing.T, seq uint64) {
	t.Helper()
	var last uint64
	moved := time.Now()
	for {
		s := g.leader(t)
		o := g.consumer(t, s)
		o.mu.RLock()
		sseq := o.sseq
		o.mu.RUnlock()
		if sseq > seq {
			return
		}
		if sseq != last {
			last, moved = sseq, time.Now()
		} else if time.Since(moved) > 15*time.Second {
			g.logState(t)
			t.Fatalf("the search stands still at %d on %s", sseq, s.Name())
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// requireNext requires these messages, and that each tells how many still come after it.
func requireNext(t *testing.T, sub *nats.Subscription, after int, seqs ...uint64) (msgs []*nats.Msg) {
	t.Helper()
	for i, seq := range seqs {
		msg, err := sub.NextMsg(30 * time.Second)
		require_NoError(t, err)
		if msg.Reply == _EMPTY_ {
			t.Fatalf("got the status %v instead of message %d", msg.Header, seq)
		}
		sseq, _, dc, _, pending := ackReplyInfo(msg.Reply)
		require_Equal(t, sseq, seq)
		require_Equal(t, dc, 1)
		require_Equal(t, pending, uint64(after+len(seqs)-1-i))
		msgs = append(msgs, msg)
	}
	return msgs
}

func (g *gapStream) ack(t *testing.T, msgs []*nats.Msg) {
	t.Helper()
	for _, msg := range msgs {
		_, err := g.nc.Request(msg.Reply, []byte("+ACK"), 10*time.Second)
		require_NoError(t, err)
	}
}

// requireEnd requires that no more messages come, and that each replica has all of them as delivered and acknowledged.
func (g *gapStream) requireEnd(t *testing.T, sub *nats.Subscription, delivered uint64) {
	t.Helper()
	if msg, err := sub.NextMsg(500 * time.Millisecond); err != nats.ErrTimeout {
		t.Fatalf("got %+v and %v after the last message", msg, err)
	}
	want := SequencePair{Consumer: delivered, Stream: gapLast}
	for _, s := range g.servers {
		o := g.consumer(t, s)
		checkFor(t, 10*time.Second, 50*time.Millisecond, func() error {
			state, err := o.store.State()
			if err != nil {
				return err
			}
			if state.Delivered != want || state.AckFloor != want || len(state.Pending) > 0 {
				return fmt.Errorf("%s has %+v", s.Name(), state)
			}
			return nil
		})
	}
}

func gapSeqs(first, last uint64) (seqs []uint64) {
	for seq := first; seq <= last; seq++ {
		seqs = append(seqs, seq)
	}
	return seqs
}

func gapFilters() (filters []string) {
	for i := range 34 {
		filters = append(filters, fmt.Sprintf("want.%d", i+1))
	}
	return filters
}

func TestJetStreamConsumerSearchDoesNotDelayRequests(t *testing.T) {
	for _, test := range []struct {
		name     string
		replicas int
		filters  []string
	}{
		{"R1", 1, gapFilters()},
		{"R3", 3, gapFilters()},
		{"R3SingleFilter", 3, []string{"want.*"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			g := newGapStream(t, test.replicas, test.filters...)
			sub := g.pull(t, 100)
			// With replicas the first messages come only once the lock is free, so they do not tell when the search begins.
			g.waitForSearch(t)

			for _, late := range []uint64{5, 6} {
				if late == 6 {
					// The search has been past the first mark, so only the second one is still to come.
					g.cfg.FilterSubjects = append(slices.Clone(test.filters), "mark")
					// A new filter needs a new count, which can read blocks too. So its time has no limit here.
					info, took := g.request(t, "$JS.API.CONSUMER.CREATE.TEST.C", g.createRequest())
					require_Equal(t, info.NumPending, late)
					t.Logf("the change of the filters took %v", took)
				}
				info := g.requestInTime(t, "an info request", "$JS.API.CONSUMER.INFO.TEST.C", nil)
				require_Equal(t, info.NumPending, late)
				info = g.requestInTime(t, "a repeated create", "$JS.API.CONSUMER.CREATE.TEST.C", g.createRequest())
				require_Equal(t, info.NumPending, late)
				require_Len(t, len(info.Config.FilterSubjects), len(g.cfg.FilterSubjects))
			}
			g.requireSearching(t)

			msgs := requireNext(t, sub, 5, gapSeqs(1, gapEarly)...)
			g.waitForSearchPast(t, gapMark2)
			msgs = append(msgs, requireNext(t, sub, 5, gapMark2)...)
			g.waitForSearchPast(t, gapLate)
			msgs = append(msgs, requireNext(t, sub, 0, gapSeqs(gapLate+1, gapLast)...)...)
			g.ack(t, msgs)
			g.requireEnd(t, sub, 11)
		})
	}
}

func TestJetStreamConsumerSearchDoesNotDelayFoundMessages(t *testing.T) {
	g := newGapStream(t, 3, gapFilters()...)
	start := time.Now()
	sub := g.pull(t, 16)
	msgs := requireNext(t, sub, 5, gapSeqs(1, gapEarly)...)
	if took := time.Since(start); took > gapLimit {
		t.Fatalf("messages that were found waited %v for the search of the next one", took)
	}
	g.requireSearching(t)
	g.waitForSearchPast(t, gapLate)
	msgs = append(msgs, requireNext(t, sub, 0, gapSeqs(gapLate+1, gapLast)...)...)
	g.ack(t, msgs)
	g.requireEnd(t, sub, 10)
}

func TestJetStreamConsumerSearchAndReset(t *testing.T) {
	g := newGapStream(t, 3, gapFilters()...)
	sub := g.pull(t, 100)
	requireNext(t, sub, 5, gapSeqs(1, gapEarly)...)
	g.waitForSearch(t)

	g.requestInTime(t, "a reset", "$JS.API.CONSUMER.RESET.TEST.C", &JSApiConsumerResetRequest{Seq: 1})
	g.requireSearching(t)
	msgs := requireNext(t, sub, 5, gapSeqs(1, gapEarly)...)
	g.waitForSearchPast(t, gapLate)
	msgs = append(msgs, requireNext(t, sub, 0, gapSeqs(gapLate+1, gapLast)...)...)
	g.ack(t, msgs)
	g.requireEnd(t, sub, 10)
}

// Without acks, an info request tells how far the search is as the ack floor. A reset to the ack floor begins there.
func TestJetStreamConsumerSearchAndResetToFloor(t *testing.T) {
	g := newGapStreamWithAcks(t, 3, AckNone, gapFilters()...)
	requireNext(t, g.pull(t, 100), 5, gapSeqs(1, gapEarly)...)
	g.waitForSearch(t)

	pause := func(until time.Time) {
		t.Helper()
		var resp JSApiConsumerPauseResponse
		g.send(t, "$JS.API.CONSUMER.PAUSE.TEST.C", &JSApiConsumerPauseRequest{PauseUntil: until}, &resp)
		require_NoError(t, resp.ToError())
	}
	pause(time.Now().Add(time.Hour))
	next := g.c.randomNonConsumerLeader(globalAccountName, "TEST", "C")
	for _, leader := range []string{"the leader that searched", "the next leader"} {
		var floor uint64
		checkFor(t, 10*time.Second, 50*time.Millisecond, func() error {
			o := g.consumer(t, g.leader(t))
			o.mu.RLock()
			paused, sseq := o.cfg.PauseUntil != nil, o.sseq
			o.mu.RUnlock()
			if !paused {
				return errors.New("the search goes on")
			}
			info, _ := g.request(t, "$JS.API.CONSUMER.INFO.TEST.C", nil)
			if floor = info.AckFloor.Stream; floor+1 != sseq {
				return fmt.Errorf("the ack floor is %d while the search stands at %d", floor, sseq)
			}
			return nil
		})
		require_LessThan(t, gapMark1, floor)

		var resp JSApiConsumerResetResponse
		g.send(t, "$JS.API.CONSUMER.RESET.TEST.C", nil, &resp)
		require_NoError(t, resp.ToError())
		if resp.ResetSeq != floor+1 {
			t.Fatalf("%s resets to %d, its ack floor was %d", leader, resp.ResetSeq, floor)
		}
		require_Equal(t, resp.NumPending, 5)
		if g.leader(t) != next {
			g.moveLead(t, next)
		}
	}

	pause(time.Time{})
	sub := g.pull(t, 100)
	g.waitForSearchPast(t, gapLate)
	requireNext(t, sub, 0, gapSeqs(gapLate+1, gapLast)...)
	g.requireEnd(t, sub, 5)
}

func TestJetStreamConsumerSearchAndNewLeader(t *testing.T) {
	g := newGapStream(t, 3, gapFilters()...)
	old := g.leader(t)
	sub := g.pull(t, 100)
	g.ack(t, requireNext(t, sub, 5, gapSeqs(1, gapEarly)...))
	g.waitForSearch(t)

	next := g.c.randomNonConsumerLeader(globalAccountName, "TEST", "C")
	var before uint64
	checkFor(t, 2*time.Second, 10*time.Millisecond, func() error {
		if before = g.position(t, next); before <= gapMark1 {
			return fmt.Errorf("a follower stands at %d while the leader searches", before)
		}
		return nil
	})
	g.moveLead(t, next)
	if g.searched(t, old, gapLate-10) {
		t.Fatal("the search was over before the lead changed")
	}
	if after := g.position(t, next); after < before || after > gapLate {
		t.Fatalf("the new leader begins at %d, it stood at %d before", after, before)
	}

	nsub := g.pull(t, 100)
	g.waitForSearchPast(t, gapLate)
	g.ack(t, requireNext(t, nsub, 0, gapSeqs(gapLate+1, gapLast)...))
	g.requireEnd(t, nsub, 10)
	for {
		msg, err := sub.NextMsg(100 * time.Millisecond)
		if err == nats.ErrTimeout {
			break
		}
		require_NoError(t, err)
		if msg.Reply != _EMPTY_ {
			t.Fatalf("the old leader delivered %q after its lead", msg.Reply)
		}
	}
}

// A create takes the lock about ten times. Between two of them it does other things.
func TestJetStreamConsumerSearchLetsRepeatedLocksThrough(t *testing.T) {
	g := newGapStream(t, 1, gapFilters()...)
	sub := g.pull(t, 100)
	requireNext(t, sub, 5, gapSeqs(1, gapEarly)...)
	g.waitForSearch(t)

	o := g.consumer(t, g.leader(t))
	start := time.Now()
	for range 20 {
		o.mu.Lock()
		o.mu.Unlock() //nolint:staticcheck // Only the wait counts.
		time.Sleep(100 * time.Microsecond)
	}
	if took := time.Since(start); took > gapLimit {
		t.Fatalf("20 turns of the lock took %v", took)
	}
	g.requireSearching(t)
}
