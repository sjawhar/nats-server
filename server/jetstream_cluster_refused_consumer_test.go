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

const refusedReader = "READER"

func consumerStoresDir(t *testing.T, s *Server, stream string) string {
	t.Helper()
	mset, err := s.globalAccount().lookupStream(stream)
	require_NoError(t, err)
	return filepath.Join(mset.store.(*fileStore).fcfg.StoreDir, consumerDir)
}

// blockConsumerStores makes the server refuse each new consumer of the stream, until the returned func is called.
func blockConsumerStores(t *testing.T, s *Server, stream string) func() {
	t.Helper()
	dir := consumerStoresDir(t, s, stream)
	require_NoError(t, os.RemoveAll(dir))
	require_NoError(t, os.WriteFile(dir, nil, defaultFilePerms))
	return func() { require_NoError(t, os.Remove(dir)) }
}

// blockReader makes the server refuse the reader, also after a restart, until the returned func is called.
func blockReader(t *testing.T, s *Server, stream string) func() {
	t.Helper()
	file := filepath.Join(consumerStoresDir(t, s, stream), refusedReader)
	require_NoError(t, os.MkdirAll(filepath.Dir(file), defaultDirPerms))
	require_NoError(t, os.WriteFile(file, nil, defaultFilePerms))
	return func() { require_NoError(t, os.Remove(file)) }
}

// holdStreams keeps the servers from creating a consumer of the stream, until the returned func is called.
func holdStreams(t *testing.T, name string, servers ...*Server) func() {
	t.Helper()
	var held []*stream
	for _, s := range servers {
		mset, err := s.globalAccount().lookupStream(name)
		require_NoError(t, err)
		held = append(held, mset)
	}
	for _, mset := range held {
		mset.mu.Lock()
	}
	return sync.OnceFunc(func() {
		for _, mset := range held {
			mset.mu.Unlock()
		}
	})
}

func readerRequest(t *testing.T, stream string, replicas int) []byte {
	t.Helper()
	req, err := json.Marshal(&CreateConsumerRequest{
		Stream: stream,
		Config: ConsumerConfig{Durable: refusedReader, AckPolicy: AckExplicit, Replicas: replicas},
	})
	require_NoError(t, err)
	return req
}

// createReader returns the server's answer. No answer at all is an error of the nats package.
func createReader(t *testing.T, nc *nats.Conn, stream string, replicas int) error {
	t.Helper()
	msg, err := nc.Request(fmt.Sprintf(JSApiDurableCreateT, stream, refusedReader), readerRequest(t, stream, replicas), 5*time.Second)
	if err != nil {
		return err
	}
	var resp JSApiConsumerCreateResponse
	require_NoError(t, json.Unmarshal(msg.Data, &resp))
	return resp.ToError()
}

func requireRefusals(t *testing.T, nc *nats.Conn, stream string, replicas, attempts int, when string) {
	t.Helper()
	for attempt := 1; attempt <= attempts; attempt++ {
		if err := createReader(t, nc, stream, replicas); !IsNatsErr(err, JSConsumerCreateErrF, JSConsumerStoreFailedErrF) {
			t.Fatalf("REFUSED_ANSWER: create %d %s got %v and not a refusal", attempt, when, err)
		}
	}
}

func readerInfo(t *testing.T, nc *nats.Conn, stream string) error {
	t.Helper()
	return readerInfoWithin(t, nc, stream, 5*time.Second)
}

func readerInfoWithin(t *testing.T, nc *nats.Conn, stream string, wait time.Duration) error {
	t.Helper()
	msg, err := nc.Request(fmt.Sprintf(JSApiConsumerInfoT, stream, refusedReader), nil, wait)
	if err != nil {
		return err
	}
	var resp JSApiConsumerInfoResponse
	require_NoError(t, json.Unmarshal(msg.Data, &resp))
	return resp.ToError()
}

func sendCreateReader(t *testing.T, nc *nats.Conn, stream string, replicas int) *nats.Subscription {
	t.Helper()
	sub, err := nc.SubscribeSync(nats.NewInbox())
	require_NoError(t, err)
	require_NoError(t, nc.PublishRequest(fmt.Sprintf(JSApiDurableCreateT, stream, refusedReader), sub.Subject, readerRequest(t, stream, replicas)))
	require_NoError(t, nc.Flush())
	return sub
}

func requireOneSuccess(t *testing.T, sub *nats.Subscription, when string) {
	t.Helper()
	for answers := 0; ; answers++ {
		wait := 10 * time.Second
		if answers > 0 {
			wait = 500 * time.Millisecond
		}
		msg, err := sub.NextMsg(wait)
		if err != nil {
			if answers != 1 {
				t.Fatalf("ONE_SUCCESS: %s got %d answers", when, answers)
			}
			return
		}
		var resp JSApiConsumerCreateResponse
		require_NoError(t, json.Unmarshal(msg.Data, &resp))
		if resp.Error != nil {
			t.Fatalf("ONE_SUCCESS: %s got a refusal as answer %d: %v", when, answers+1, resp.Error)
		}
	}
}

func requireOneRefusal(t *testing.T, sub *nats.Subscription, when string) {
	t.Helper()
	msg, err := sub.NextMsg(10 * time.Second)
	if err != nil {
		t.Fatalf("REFUSED_ANSWER: %s got no answer: %v", when, err)
	}
	var resp JSApiConsumerCreateResponse
	require_NoError(t, json.Unmarshal(msg.Data, &resp))
	if !IsNatsErr(resp.ToError(), JSConsumerCreateErrF, JSConsumerStoreFailedErrF) {
		t.Fatalf("REFUSED_ANSWER: %s got %v and not a refusal", when, resp.ToError())
	}
}

// watchAnswers returns a func that checks that the servers have sent one answer to the newest request for the reader.
// The first answer ends the reply subject that the servers know, so the client can't see a second one.
func watchAnswers(t *testing.T, ml *Server) func(when string) {
	t.Helper()
	nc, err := nats.Connect(ml.ClientURL(), nats.UserInfo("admin", "s3cr3t!"))
	require_NoError(t, err)
	t.Cleanup(nc.Close)
	sub, err := nc.SubscribeSync(replyPrefix + ">")
	require_NoError(t, err)
	require_NoError(t, nc.Flush())
	return func(when string) {
		t.Helper()
		var reply string
		waitReader(t, ml, "TEST", "has no reader", func(ca *consumerAssignment) bool {
			if ca != nil {
				reply = ca.Reply
			}
			return ca != nil
		})
		var answers int
		for {
			msg, err := sub.NextMsg(500 * time.Millisecond)
			if err != nil {
				break
			}
			if msg.Subject == reply {
				answers++
			}
		}
		if answers != 1 {
			t.Fatalf("ONE_ANSWER: the servers sent %d answers to %s", answers, when)
		}
	}
}

// requireEarly waits until the metadata leader keeps so many refusals of a request that it has not applied yet.
// Without them the test goes on, to show what the client gets then.
func requireEarly(t *testing.T, ml *Server, want int) {
	t.Helper()
	js := ml.getJetStream()
	if err := checkForErr(10*time.Second, 10*time.Millisecond, func() error {
		js.mu.RLock()
		defer js.mu.RUnlock()
		var kept int
		if inflight := js.cluster.inflightConsumers[globalAccountName]["TEST"][refusedReader]; inflight != nil {
			for _, result := range inflight.early {
				if result.Reply == inflight.Reply {
					kept++
				}
			}
		}
		if kept != want {
			return fmt.Errorf("the metadata leader keeps %d early refusals, want %d", kept, want)
		}
		return nil
	}); err != nil {
		t.Errorf("EARLY_KEPT: %v", err)
	}
}

// waitReader waits until the server's own assignment of the reader satisfies the condition.
func waitReader(t *testing.T, s *Server, stream, what string, ok func(ca *consumerAssignment) bool) {
	t.Helper()
	js := s.getJetStream()
	checkFor(t, 10*time.Second, 10*time.Millisecond, func() error {
		js.mu.RLock()
		defer js.mu.RUnlock()
		if !ok(js.consumerAssignment(globalAccountName, stream, refusedReader)) {
			return fmt.Errorf("server %s: %s", s.Name(), what)
		}
		return nil
	})
}

func couldNotCreate(ca *consumerAssignment) bool { return ca != nil && ca.err != nil }

// watchRefusals returns a func that waits for so many refusals from the servers, and returns them.
func watchRefusals(t *testing.T, c *cluster) func(count int) [][]byte {
	t.Helper()
	nc, err := nats.Connect(c.randomServer().ClientURL(), nats.UserInfo("admin", "s3cr3t!"))
	require_NoError(t, err)
	t.Cleanup(nc.Close)
	sub, err := nc.SubscribeSync(consumerAssignmentSubj)
	require_NoError(t, err)
	require_NoError(t, nc.Flush())
	return func(count int) [][]byte {
		t.Helper()
		var refusals [][]byte
		for i := range count {
			msg, err := sub.NextMsg(10 * time.Second)
			if err != nil {
				t.Fatalf("REFUSED_SENT: %d of %d refusals: %v", i, count, err)
			}
			refusals = append(refusals, msg.Data)
		}
		return refusals
	}
}

func others(c *cluster, s *Server) []*Server {
	var servers []*Server
	for _, o := range c.servers {
		if o != s {
			servers = append(servers, o)
		}
	}
	return servers
}

// Too few servers can create the reader. Each create gets the refusal, also after a restart, and the reader stays assigned.
func TestJetStreamClusterRefusedConsumerAnswersEachRequest(t *testing.T) {
	for _, test := range []struct {
		name     string
		replicas int
	}{
		{"two-of-three", 3},
		{"one-copy", 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := createJetStreamClusterExplicit(t, "REFUSED", 3)
			defer c.shutdown()
			stays := c.randomNonLeader()
			nc, js := jsClientConnect(t, stays)
			defer nc.Close()
			_, err := js.AddStream(&nats.StreamConfig{Name: "TEST", Subjects: []string{"foo"}, Replicas: 3})
			require_NoError(t, err)
			for _, s := range c.servers {
				c.waitOnStreamCurrent(s, globalAccountName, "TEST")
			}

			refusing := others(c, stays)
			if test.replicas == 1 {
				refusing = append(refusing, stays)
			}
			var unblock []func()
			for _, s := range refusing {
				unblock = append(unblock, blockReader(t, s, "TEST"))
			}
			requireRefusals(t, nc, "TEST", test.replicas, 3, "before the restart")

			restart := refusing[0]
			restart.Shutdown()
			restart.WaitForShutdown()
			restart = c.restartServer(restart)
			c.waitOnLeader()
			c.waitOnServerCurrent(restart)
			c.waitOnStreamCurrent(restart, globalAccountName, "TEST")
			requireRefusals(t, nc, "TEST", test.replicas, 3, "after the restart")
			for _, s := range c.servers {
				waitReader(t, s, "TEST", "has no reader", func(ca *consumerAssignment) bool { return ca != nil })
			}

			for _, restore := range unblock {
				restore()
			}
			// The create that makes the reader gets no answer, the next one does.
			checkFor(t, 30*time.Second, 100*time.Millisecond, func() error { return createReader(t, nc, "TEST", test.replicas) })
			require_NoError(t, readerInfo(t, nc, "TEST"))
			requireOneSuccess(t, sendCreateReader(t, nc, "TEST", test.replicas), "a create of the running reader")
		})
	}
}

// One server of three refuses before the others have created the reader. The client gets the leader's success.
func TestJetStreamClusterOneRefusalLeavesLeaderToAnswer(t *testing.T) {
	for _, refusing := range []string{"meta-leader", "follower"} {
		t.Run(refusing, func(t *testing.T) {
			c := createJetStreamClusterExplicit(t, "REFUSED", 3)
			defer c.shutdown()
			refused := watchRefusals(t, c)
			nc, js := jsClientConnect(t, c.randomServer())
			defer nc.Close()
			_, err := js.AddStream(&nats.StreamConfig{Name: "TEST", Subjects: []string{"foo"}, Replicas: 3})
			require_NoError(t, err)
			for _, s := range c.servers {
				c.waitOnStreamCurrent(s, globalAccountName, "TEST")
			}

			s := c.leader()
			if refusing == "follower" {
				s = c.randomNonLeader()
			}
			blockConsumerStores(t, s, "TEST")
			release := holdStreams(t, "TEST", others(c, s)...)
			defer release()
			answers := sendCreateReader(t, nc, "TEST", 3)
			refused(1)
			// Let the refusal reach the meta leader.
			time.Sleep(250 * time.Millisecond)
			release()
			requireOneSuccess(t, answers, "the first create")
			for range 3 {
				requireOneSuccess(t, sendCreateReader(t, nc, "TEST", 3), "a repeated create")
			}
			require_NoError(t, readerInfo(t, nc, "TEST"))

			// The server that refused must not answer for a leader that is only busy.
			mset, err := c.consumerLeader(globalAccountName, "TEST", refusedReader).globalAccount().lookupStream("TEST")
			require_NoError(t, err)
			o := mset.lookupConsumer(refusedReader)
			o.mu.Lock()
			time.AfterFunc(2500*time.Millisecond, o.mu.Unlock)
			if err := readerInfo(t, nc, "TEST"); err != nil {
				t.Fatalf("BUSY_INFO: expected the answer of the busy leader, got %v", err)
			}
		})
	}
}

// A client asks twice for a new reader before it has a leader. Only a leader can report success, and it does so
// for both requests. If two of three servers refuse, the one that created the reader must not report success.
func TestJetStreamClusterSecondCreateBeforeLeader(t *testing.T) {
	for _, refuse := range []bool{true, false} {
		name := "all-create"
		if refuse {
			name = "two-refuse"
		}
		t.Run(name, func(t *testing.T) {
			c := createJetStreamClusterExplicit(t, "REFUSED", 3)
			defer c.shutdown()
			ml := c.leader()
			nc, js := jsClientConnect(t, ml)
			defer nc.Close()
			_, err := js.AddStream(&nats.StreamConfig{Name: "TEST", Subjects: []string{"foo"}, Replicas: 3})
			require_NoError(t, err)
			for _, s := range c.servers {
				c.waitOnStreamCurrent(s, globalAccountName, "TEST")
			}
			var unblock []func()
			if refuse {
				for _, s := range others(c, ml) {
					unblock = append(unblock, blockConsumerStores(t, s, "TEST"))
				}
			}

			release := holdStreams(t, "TEST", others(c, ml)...)
			defer release()
			first := sendCreateReader(t, nc, "TEST", 3)
			var firstReply string
			waitReader(t, ml, "TEST", "has no first request", func(ca *consumerAssignment) bool {
				if ca != nil {
					firstReply = ca.Reply
				}
				return ca != nil
			})
			second := sendCreateReader(t, nc, "TEST", 3)
			waitReader(t, ml, "TEST", "has no second request", func(ca *consumerAssignment) bool { return ca != nil && ca.Reply != firstReply })
			release()
			if !refuse {
				requireOneSuccess(t, first, "the first create")
				requireOneSuccess(t, second, "the second create")
				require_NoError(t, readerInfo(t, nc, "TEST"))
				return
			}

			msg, err := second.NextMsg(10 * time.Second)
			require_NoError(t, err)
			var resp JSApiConsumerCreateResponse
			require_NoError(t, json.Unmarshal(msg.Data, &resp))
			if !IsNatsErr(resp.ToError(), JSConsumerCreateErrF, JSConsumerStoreFailedErrF) {
				t.Fatalf("REFUSED_ANSWER: the second create got %v and not a refusal", resp.ToError())
			}
			requireRefusals(t, nc, "TEST", 3, 3, "of a reader that never had a leader")
			// The server that created the reader answers when it has had no leader for the interval.
			checkFor(t, 2*lostQuorumInterval, 50*time.Millisecond, func() error {
				if err := readerInfoWithin(t, nc, "TEST", time.Second); !IsNatsErr(err, JSClusterNotAvailErr) {
					return fmt.Errorf("REFUSED_INFO: expected that the reader is unavailable, got %v", err)
				}
				return nil
			})
			for _, restore := range unblock {
				restore()
			}
			checkFor(t, 30*time.Second, 100*time.Millisecond, func() error { return createReader(t, nc, "TEST", 3) })
			require_NoError(t, readerInfo(t, nc, "TEST"))
		})
	}
}

// A slow server refuses the first reader after a second one with the same name was asked for.
func TestJetStreamClusterOldRefusalDoesNotAnswerNewConsumer(t *testing.T) {
	c := createJetStreamClusterExplicit(t, "REFUSED", 3)
	defer c.shutdown()
	nc, js := jsClientConnect(t, c.randomServer())
	defer nc.Close()

	var name string
	var slow *Server
	ml := c.leader()
	for i := 0; i < 50 && (slow == nil || slow == ml); i++ {
		name = fmt.Sprintf("S%d", i)
		_, err := js.AddStream(&nats.StreamConfig{Name: name, Subjects: []string{name}, Replicas: 1})
		require_NoError(t, err)
		c.waitOnStreamLeader(globalAccountName, name)
		slow = c.streamLeader(globalAccountName, name)
	}
	require_True(t, slow != ml)

	// The delete of the first reader also removes this file, so only the first create is refused.
	dir := consumerStoresDir(t, slow, name)
	require_NoError(t, os.MkdirAll(dir, defaultDirPerms))
	require_NoError(t, os.WriteFile(filepath.Join(dir, refusedReader), nil, defaultFilePerms))
	release := holdStreams(t, name, slow)
	defer release()

	sendCreateReader(t, nc, name, 1)
	var firstReply string
	waitReader(t, ml, name, "has no first reader", func(ca *consumerAssignment) bool {
		if ca != nil {
			firstReply = ca.Reply
		}
		return ca != nil
	})
	require_NoError(t, nc.PublishRequest(fmt.Sprintf(JSApiConsumerDeleteT, name, refusedReader), nats.NewInbox(), nil))
	waitReader(t, ml, name, "still has the first reader", func(ca *consumerAssignment) bool { return ca == nil })
	answers := sendCreateReader(t, nc, name, 1)
	waitReader(t, ml, name, "has no second reader", func(ca *consumerAssignment) bool { return ca != nil && ca.Reply != firstReply })

	release()
	requireOneSuccess(t, answers, "the second reader's create")
	require_NoError(t, readerInfo(t, nc, name))
}

// The metadata leader applies one request after the other and tries to create the reader each time. The others can refuse
// a request after it has applied it, or before, while it still tries the one before. Each request gets one answer.
func TestJetStreamClusterRefusalsBeforeMetaLeaderApplies(t *testing.T) {
	c := createJetStreamClusterExplicit(t, "REFUSED", 3)
	defer c.shutdown()
	ml := c.leader()
	nc, js := jsClientConnect(t, ml)
	defer nc.Close()
	_, err := js.AddStream(&nats.StreamConfig{Name: "TEST", Subjects: []string{"foo"}, Replicas: 3})
	require_NoError(t, err)
	for _, s := range c.servers {
		c.waitOnStreamCurrent(s, globalAccountName, "TEST")
		blockReader(t, s, "TEST")
	}
	refused := watchRefusals(t, c)
	requireOneAnswer := watchAnswers(t, ml)
	releaseLeader := holdStreams(t, "TEST", ml)
	defer releaseLeader()
	releaseOthers := holdStreams(t, "TEST", others(c, ml)...)
	defer releaseOthers()

	first := sendCreateReader(t, nc, "TEST", 3)
	waitReader(t, ml, "TEST", "has no first request", func(ca *consumerAssignment) bool { return ca != nil })
	releaseOthers()
	refused(2)
	requireOneRefusal(t, first, "the create that the others refused last")

	second := sendCreateReader(t, nc, "TEST", 3)
	refused(2)
	requireEarly(t, ml, 2)
	releaseLeader()
	requireOneRefusal(t, second, "the create that the others refused first")
	refused(1)
	requireOneAnswer("the create that the others refused first")

	// One refuses first and one last. The first one and the leader's own are enough, and the last one is no second answer.
	releaseLeader = holdStreams(t, "TEST", ml)
	defer releaseLeader()
	third := sendCreateReader(t, nc, "TEST", 3)
	refused(2)
	// The answer shows that the metadata leader has applied this request. It still tries to create the reader for it.
	requireOneRefusal(t, third, "the third create")
	releaseLast := holdStreams(t, "TEST", others(c, ml)[1])
	defer releaseLast()
	fourth := sendCreateReader(t, nc, "TEST", 3)
	refused(1)
	requireEarly(t, ml, 1)
	releaseLeader()
	requireOneRefusal(t, fourth, "the create that one server refused first")
	releaseLast()
	refused(3)
	requireOneAnswer("the create that one server refused first")
	requireRefusals(t, nc, "TEST", 3, 3, "after that")
}

// The metadata leader keeps early refusals of its newest request only, and one for each member.
func TestJetStreamClusterEarlyRefusalsAreBounded(t *testing.T) {
	c := createJetStreamClusterExplicit(t, "REFUSED", 3)
	defer c.shutdown()
	nc, js := jsClientConnect(t, c.randomServer())
	defer nc.Close()
	_, err := js.AddStream(&nats.StreamConfig{Name: "TEST", Subjects: []string{"foo"}, Replicas: 3})
	require_NoError(t, err)
	require_NoError(t, createReader(t, nc, "TEST", 3))
	c.waitOnConsumerLeader(globalAccountName, "TEST", refusedReader)
	ml := c.leader()
	// It learns late that the reader runs, and would mark it as answered again.
	waitReader(t, ml, "TEST", "does not know that the reader runs", func(ca *consumerAssignment) bool {
		return ca != nil && ca.hasResponded()
	})
	mjs := ml.getJetStream()

	mjs.mu.Lock()
	ca := mjs.consumerAssignment(globalAccountName, "TEST", refusedReader)
	ca.clearResponded()
	peers := ca.Group.Peers
	mjs.mu.Unlock()
	propose := func(reply string) *consumerAssignment {
		mjs.mu.Lock()
		defer mjs.mu.Unlock()
		next := ca.copyGroup()
		next.Reply = reply
		mjs.cluster.trackInflightConsumerProposal(globalAccountName, "TEST", next, false)
		return next
	}
	refuse := func(reply, peer string) {
		result := &consumerAssignmentResult{Account: globalAccountName, Stream: "TEST", Consumer: refusedReader, Reply: reply, Peer: peer, Response: &JSApiConsumerCreateResponse{}}
		result.Response.Error = NewJSConsumerStoreFailedError(errors.New("synthetic store error"))
		b, err := json.Marshal(result)
		require_NoError(t, err)
		mjs.processConsumerAssignmentResults(nil, nil, nil, _EMPTY_, _EMPTY_, b)
	}
	requireKept := func(next *consumerAssignment, want ...string) {
		t.Helper()
		mjs.mu.Lock()
		defer mjs.mu.Unlock()
		var kept []string
		for _, result := range mjs.cluster.takeEarlyRefusals(globalAccountName, "TEST", next) {
			kept = append(kept, result.Reply+" "+result.Peer)
		}
		if !slices.Equal(kept, want) {
			t.Fatalf("EARLY_KEPT: for %s: got %q, want %q", next.Reply, kept, want)
		}
	}

	second := propose("second")
	for range 100 {
		refuse("second", peers[0])
		refuse("earlier", peers[1])
		refuse("second", "other")
	}
	requireKept(second, "second "+peers[0])

	refuse("second", peers[0])
	third := propose("third")
	refuse("second", peers[1])
	refuse("third", peers[1])
	refuse("third", peers[2])
	requireKept(second)
	requireKept(third, "third "+peers[1], "third "+peers[2])

	// None of them is for the request that was applied.
	mjs.mu.RLock()
	defer mjs.mu.RUnlock()
	if ca.hasResponded() || len(ca.refusals) > 0 {
		t.Fatalf("EARLY_KEPT: they ended the request before: answered %v, refusals %q", ca.hasResponded(), ca.refusals)
	}
}

// Two servers fail to write an update of a running reader, and say so before its leader has applied the update.
// They keep the reader, so the client gets the success of the leader and no refusal.
func TestJetStreamClusterFailedUpdateIsNoRefusal(t *testing.T) {
	for _, leads := range []string{"metadata-leader", "other-server"} {
		t.Run(leads, func(t *testing.T) {
			c := createJetStreamClusterExplicit(t, "REFUSED", 3)
			defer c.shutdown()
			ml := c.leader()
			leader := ml
			if leads == "other-server" {
				leader = c.randomNonLeader()
			}
			nc, js := jsClientConnect(t, ml)
			defer nc.Close()
			_, err := js.AddStream(&nats.StreamConfig{Name: "TEST", Subjects: []string{"foo"}, Replicas: 3})
			require_NoError(t, err)
			for _, s := range c.servers {
				c.waitOnStreamCurrent(s, globalAccountName, "TEST")
			}
			require_NoError(t, createReader(t, nc, "TEST", 3))

			reader := func(s *Server) *consumer {
				mset, err := s.globalAccount().lookupStream("TEST")
				require_NoError(t, err)
				return mset.lookupConsumer(refusedReader)
			}
			checkFor(t, 30*time.Second, 100*time.Millisecond, func() error {
				for _, s := range c.servers {
					o := reader(s)
					if o == nil {
						return fmt.Errorf("server %s has no reader yet", s.Name())
					}
					if s != leader && o.IsLeader() {
						o.raftNode().StepDown(leader.Node())
					}
				}
				if !reader(leader).IsLeader() {
					return fmt.Errorf("server %s does not lead the reader yet", leader.Name())
				}
				return nil
			})
			for _, s := range c.servers {
				waitReader(t, s, "TEST", "does not know that the reader runs", func(ca *consumerAssignment) bool {
					return ca != nil && ca.hasResponded()
				})
			}
			for _, s := range others(c, leader) {
				// The store writes a new configuration to this name first.
				require_NoError(t, os.Mkdir(filepath.Join(consumerStoresDir(t, s, "TEST"), refusedReader, JetStreamMetaFile+metaTmpSuffix), defaultDirPerms))
			}

			send := func(cfg ConsumerConfig) *nats.Subscription {
				t.Helper()
				cfg.AckPolicy, cfg.Replicas = AckExplicit, 3
				req, err := json.Marshal(&CreateConsumerRequest{Stream: "TEST", Config: cfg})
				require_NoError(t, err)
				sub, err := nc.SubscribeSync(nats.NewInbox())
				require_NoError(t, err)
				require_NoError(t, nc.PublishRequest(fmt.Sprintf(JSApiDurableCreateT, "TEST", cfg.Durable), sub.Subject, req))
				require_NoError(t, nc.Flush())
				return sub
			}
			refused := watchRefusals(t, c)
			requireOneAnswer := watchAnswers(t, ml)
			release := holdStreams(t, "TEST", leader)
			defer release()
			// The leader still tries to create this one when the others apply the update.
			send(ConsumerConfig{Durable: "OTHER"})
			ljs := leader.getJetStream()
			checkFor(t, 10*time.Second, 10*time.Millisecond, func() error {
				ljs.mu.RLock()
				defer ljs.mu.RUnlock()
				if ljs.consumerAssignment(globalAccountName, "TEST", "OTHER") == nil {
					return errors.New("the leader has not applied the other create")
				}
				return nil
			})
			update := ConsumerConfig{Durable: refusedReader, Description: "updated"}
			answers := send(update)
			for _, failure := range refused(2) {
				// It can still be on its way to the metadata leader. If it is not, a second one changes nothing.
				ml.getJetStream().processConsumerAssignmentResults(nil, nil, nil, _EMPTY_, _EMPTY_, failure)
			}
			release()
			requireOneSuccess(t, answers, "the update")
			requireOneAnswer("the update")

			require_Equal(t, reader(leader).config().Description, update.Description)
			for _, s := range c.servers {
				if o := reader(s); o == nil || o.raftNode() == nil {
					t.Fatalf("server %s does not run the reader any more", s.Name())
				}
			}
			require_NoError(t, readerInfo(t, nc, "TEST"))
		})
	}
}

// Servers lose an older reader. A last copy stays, and each create is still answered.
func TestJetStreamClusterBrokenConsumerKeepsAnswering(t *testing.T) {
	t.Run("two-of-three", func(t *testing.T) { testBrokenConsumerKeepsAnswering(t, 2) })
	t.Run("all-three", func(t *testing.T) { testBrokenConsumerKeepsAnswering(t, 3) })
}

func testBrokenConsumerKeepsAnswering(t *testing.T, lost int) {
	c := createJetStreamClusterExplicit(t, "REFUSED", 3)
	defer c.shutdown()
	nc, js := jsClientConnect(t, c.randomServer())
	_, err := js.AddStream(&nats.StreamConfig{Name: "TEST", Subjects: []string{"foo"}, Replicas: 3})
	require_NoError(t, err)
	require_NoError(t, createReader(t, nc, "TEST", 3))
	c.waitOnConsumerLeader(globalAccountName, "TEST", refusedReader)
	nc.Close()

	age := func() {
		for _, s := range c.servers {
			js := s.getJetStream()
			js.mu.Lock()
			if ca := js.consumerAssignment(globalAccountName, "TEST", refusedReader); ca != nil {
				ca.Created = time.Now().Add(-time.Hour)
			}
			js.mu.Unlock()
		}
	}
	age()
	var broken []string
	for _, s := range slices.Clone(c.servers[:lost]) {
		file := filepath.Join(consumerStoresDir(t, s, "TEST"), refusedReader)
		s.Shutdown()
		s.WaitForShutdown()
		require_NoError(t, os.RemoveAll(file))
		require_NoError(t, os.WriteFile(file, nil, defaultFilePerms))
		broken = append(broken, file)
		s = c.restartServer(s)
		c.waitOnLeader()
		c.waitOnServerCurrent(s)
		c.waitOnStreamCurrent(s, globalAccountName, "TEST")
		waitReader(t, s, "TEST", "did not try to recover the reader", couldNotCreate)
		age()
	}
	// The last copy can lead until it notices that it has no quorum. A leader still reports success.
	for _, s := range c.servers[lost:] {
		mset, err := s.globalAccount().lookupStream("TEST")
		require_NoError(t, err)
		checkFor(t, 4*lostQuorumInterval, 50*time.Millisecond, func() error {
			if o := mset.lookupConsumer(refusedReader); o != nil && o.IsLeader() {
				return errors.New("the last copy still leads the reader")
			}
			return nil
		})
	}

	nc, _ = jsClientConnect(t, c.randomServer())
	defer nc.Close()
	requireRefusals(t, nc, "TEST", 3, 3, "after the servers lost the reader")
	for _, s := range c.servers[lost:] {
		// Only a server with a copy can know that there is no leader.
		// It says so only once its copy is old enough, and gives no answer until then.
		js := s.getJetStream()
		checkFor(t, 2*lostQuorumInterval, 50*time.Millisecond, func() error {
			js.mu.RLock()
			group := js.consumerAssignment(globalAccountName, "TEST", refusedReader).Group
			js.mu.RUnlock()
			if !js.isGroupLeaderless(group) {
				return errors.New("the last copy does not know yet that the reader has no leader")
			}
			return nil
		})
		if err := readerInfo(t, nc, "TEST"); !IsNatsErr(err, JSClusterNotAvailErr) {
			t.Fatalf("BROKEN_INFO: expected that the reader is unavailable, got %v", err)
		}
		mset, err := s.globalAccount().lookupStream("TEST")
		require_NoError(t, err)
		if mset.lookupConsumer(refusedReader) == nil {
			t.Fatal("BROKEN_KEPT: the last copy of the reader is gone")
		}
	}

	for _, file := range broken {
		require_NoError(t, os.Remove(file))
	}
	checkFor(t, 30*time.Second, 100*time.Millisecond, func() error { return createReader(t, nc, "TEST", 3) })
	require_NoError(t, readerInfo(t, nc, "TEST"))
}

// The metadata leader counts servers and not refusals, and only those that name the request. The reader stays in each case.
func TestJetStreamClusterRefusalsCountServersOfRequest(t *testing.T) {
	c := createJetStreamClusterExplicit(t, "REFUSED", 3)
	defer c.shutdown()
	nc, js := jsClientConnect(t, c.randomServer())
	defer nc.Close()
	_, err := js.AddStream(&nats.StreamConfig{Name: "TEST", Subjects: []string{"foo"}, Replicas: 3})
	require_NoError(t, err)
	require_NoError(t, createReader(t, nc, "TEST", 3))
	c.waitOnConsumerLeader(globalAccountName, "TEST", refusedReader)
	ml := c.leader()
	// It learns late that the reader runs, and would mark it as answered again.
	waitReader(t, ml, "TEST", "does not know that the reader runs", func(ca *consumerAssignment) bool {
		return ca != nil && ca.hasResponded()
	})

	mjs := ml.getJetStream()
	for _, test := range []struct {
		name    string
		names   func(ca *consumerAssignment, i int) (reply, peer string)
		answers bool
		update  bool
	}{
		{"two servers", func(ca *consumerAssignment, i int) (string, string) { return ca.Reply, ca.Group.Peers[i] }, true, false},
		{"one server that restarts", func(ca *consumerAssignment, _ int) (string, string) { return ca.Reply, ca.Group.Peers[0] }, false, false},
		{"two servers for an earlier request", func(ca *consumerAssignment, i int) (string, string) { return "earlier", ca.Group.Peers[i] }, false, false},
		{"servers without a copy", func(ca *consumerAssignment, i int) (string, string) { return ca.Reply, fmt.Sprintf("other-%d", i) }, false, false},
		{"older servers", func(*consumerAssignment, int) (string, string) { return _EMPTY_, _EMPTY_ }, true, false},
		{"two servers that failed to update it", func(ca *consumerAssignment, i int) (string, string) { return ca.Reply, ca.Group.Peers[i] }, true, true},
	} {
		var results [2][]byte
		mjs.mu.Lock()
		ca := mjs.consumerAssignment(globalAccountName, "TEST", refusedReader)
		ca.clearResponded()
		ca.refusals, ca.err, ca.Created = nil, nil, time.Now()
		for i := range results {
			result := &consumerAssignmentResult{Account: globalAccountName, Stream: "TEST", Consumer: refusedReader, Response: &JSApiConsumerCreateResponse{}}
			result.Reply, result.Peer = test.names(ca, i)
			result.Response.Error = NewJSConsumerStoreFailedError(errors.New("synthetic store error"))
			if test.update {
				result.Response.Error = NewJSConsumerNameExistError()
			}
			results[i], err = json.Marshal(result)
		}
		mjs.mu.Unlock()
		require_NoError(t, err)
		for _, b := range results {
			mjs.processConsumerAssignmentResults(nil, nil, nil, _EMPTY_, _EMPTY_, b)
		}
		mjs.mu.RLock()
		answered, stays := ca.hasResponded(), mjs.consumerAssignmentOrInflight(globalAccountName, "TEST", refusedReader) == ca
		counted, failed := len(ca.refusals), ca.err
		mjs.mu.RUnlock()
		if answered != test.answers || !stays {
			t.Fatalf("REFUSAL_COUNT: refusals of %s: answered %v, and the reader stays: %v", test.name, answered, stays)
		}
		if test.update && (counted > 0 || failed != nil) {
			t.Fatalf("REFUSAL_COUNT: refusals of %s: %d counted, and the reader has the error: %v", test.name, counted, failed)
		}
	}
	require_NoError(t, readerInfo(t, nc, "TEST"))
}
