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

//go:build !skip_store_tests && !skip_js_tests

package server

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

// lastSeqStream is a stream whose writes name the last sequence of their subject.
type lastSeqStream struct {
	t    *testing.T
	s    *Server
	nc   *nats.Conn
	js   nats.JetStreamContext
	mset *stream
	fs   *fileStore
}

func newLastSeqStream(t *testing.T, cfg StreamConfig) *lastSeqStream {
	t.Helper()
	cfg.Name, cfg.Subjects, cfg.Storage = "KV", []string{"kv.*"}, FileStorage
	c := &lastSeqStream{t: t, s: RunBasicJetStreamServer(t)}
	t.Cleanup(func() {
		c.nc.Close()
		c.s.Shutdown()
	})
	c.connect()
	addStream(t, c.nc, &cfg)
	c.lookup()
	return c
}

func (c *lastSeqStream) connect() {
	c.t.Helper()
	c.nc, c.js = jsClientConnect(c.t, c.s)
}

// lookup finds the stream and its store on the running server.
func (c *lastSeqStream) lookup() {
	c.t.Helper()
	mset, err := c.s.globalAccount().lookupStream("KV")
	require_NoError(c.t, err)
	c.mset, c.fs = mset, mset.store.(*fileStore)
}

// restart stops the server and starts it again on the same files.
func (c *lastSeqStream) restart() {
	c.t.Helper()
	sd := c.s.JetStreamConfig().StoreDir
	c.nc.Close()
	c.s.Shutdown()
	c.s = RunJetStreamServerOnPort(-1, sd)
	c.connect()
	c.lookup()
}

// kill starts the server again on what its files hold now, before it has stopped.
func (c *lastSeqStream) kill() {
	c.t.Helper()
	left := filepath.Join(c.t.TempDir(), JetStreamStoreDir)
	require_NoError(c.t, os.CopyFS(left, os.DirFS(c.s.JetStreamConfig().StoreDir)))
	c.nc.Close()
	c.s.Shutdown()
	c.s = RunJetStreamServerOnPort(-1, left)
	c.connect()
	c.lookup()
}

// store stores a message for each subject, and lets the next one after each group begin a new block.
func (c *lastSeqStream) store(blocks ...[]string) {
	c.t.Helper()
	for _, subjs := range blocks {
		for _, subj := range subjs {
			c.storeWithTTL(subj, _EMPTY_)
		}
		c.beginBlock()
	}
}

func (c *lastSeqStream) beginBlock() {
	c.t.Helper()
	c.fs.mu.Lock()
	defer c.fs.mu.Unlock()
	_, err := c.fs.newMsgBlockForWrite()
	require_NoError(c.t, err)
}

func (c *lastSeqStream) storeWithTTL(subj, ttl string) {
	c.t.Helper()
	m := nats.NewMsg("kv." + subj)
	m.Data = []byte("value")
	if ttl != _EMPTY_ {
		m.Header.Set(JSMessageTTL, ttl)
	}
	_, err := c.js.PublishMsg(m)
	require_NoError(c.t, err)
}

// forgetBlocks drops what the store holds of its blocks in memory, as it does itself for a block that nobody uses.
func (c *lastSeqStream) forgetBlocks() {
	c.t.Helper()
	require_NoError(c.t, c.fs.FlushAllPending())
	c.fs.mu.Lock()
	defer c.fs.mu.Unlock()
	for _, mb := range c.fs.blks {
		mb.mu.Lock()
		mb.fss = nil
		mb.clearCacheAndOffset()
		mb.mu.Unlock()
	}
}

// publish writes to a subject and names the last sequence that it expects there.
func (c *lastSeqStream) publish(subj string, expected uint64) (uint64, error) {
	pa, err := c.js.Publish("kv."+subj, []byte("next"), nats.ExpectLastSequencePerSubject(expected))
	if err != nil {
		return 0, err
	}
	return pa.Sequence, nil
}

// requireKnown fails unless the store has seq in memory as the last sequence of the subject.
func (c *lastSeqStream) requireKnown(subj string, seq uint64) {
	c.t.Helper()
	c.fs.mu.RLock()
	defer c.fs.mu.RUnlock()
	info, ok := c.fs.psim.Find([]byte("kv." + subj))
	require_True(c.t, ok)
	require_Equal(c.t, atomic.LoadUint64(&info.last), seq)
}

// requireRefused fails if a write that expects old is stored, or refused for anything but the subject's last sequence.
func (c *lastSeqStream) requireRefused(subj string, old, last uint64) {
	c.t.Helper()
	seq, err := c.publish(subj, old)
	if err == nil {
		c.t.Fatalf("a write that expects %d as the last sequence was stored as %d, but the last sequence is %d", old, seq, last)
	}
	require_Contains(c.t, err.Error(), fmt.Sprintf("wrong last sequence: %d", last))
}

// requireMoved fails unless a write that expects old is refused, and one that expects the last sequence is stored.
func (c *lastSeqStream) requireMoved(subj string, old, last uint64) {
	c.t.Helper()
	c.requireRefused(subj, old, last)
	_, err := c.publish(subj, last)
	require_NoError(c.t, err)
}

func (c *lastSeqStream) waitForMsgs(msgs uint64) {
	c.t.Helper()
	checkFor(c.t, 10*time.Second, 10*time.Millisecond, func() error {
		var state StreamState
		c.fs.FastState(&state)
		if state.Msgs != msgs {
			return fmt.Errorf("%d messages, want %d", state.Msgs, msgs)
		}
		return nil
	})
}

// change rewrites the file of the block that holds seq, once the block is no longer in memory. edit gets the content
// and where the message's record begins and ends, and returns the new content.
func (c *lastSeqStream) change(seq uint64, edit func(mb *msgBlock, buf []byte, start, end int) []byte) {
	c.t.Helper()
	c.forgetBlocks()
	c.fs.mu.RLock()
	mb := c.fs.selectMsgBlock(seq)
	c.fs.mu.RUnlock()
	require_NotNil(c.t, mb)
	mb.mu.Lock()
	defer mb.mu.Unlock()
	buf, err := os.ReadFile(mb.mfn)
	require_NoError(c.t, err)
	le := binary.LittleEndian
	for start := 0; start < len(buf); {
		end := start + int(le.Uint32(buf[start:])&^hbit)
		if le.Uint64(buf[start+4:]) == seq {
			require_NoError(c.t, os.WriteFile(mb.mfn, edit(mb, buf, start, end), defaultFilePerms))
			return
		}
		start = end
	}
	c.t.Fatalf("message %d is not in block %d", seq, mb.index)
}

// eraseOnDisk marks a message as erased in the block's file only. The store finds that out when it reads the block,
// and then builds the block's state anew.
func (c *lastSeqStream) eraseOnDisk(seq uint64) {
	c.t.Helper()
	c.change(seq, func(mb *msgBlock, buf []byte, start, end int) []byte {
		require_Equal(c.t, binary.LittleEndian.Uint32(buf[start:])&hbit, 0)
		binary.LittleEndian.PutUint64(buf[start+4:], seq|ebit)
		mb.hh.Reset()
		mb.hh.Write(buf[start+4 : start+20])
		mb.hh.Write(buf[start+msgHdrSize : end-recordHashSize])
		copy(buf[end-recordHashSize:end], mb.hh.Sum(nil))
		return buf
	})
}

// newLastSeqStreamAfterLoss returns a stream that has lost message 2 of subject "a", which has message 4 left. The
// store's index still counts both, so it keeps the subject after message 4 is gone as well. Message 5 follows in the
// same block, and 6 and 7 in the next one. If pauseBefore is set, that message comes noticeably later than those before.
func newLastSeqStreamAfterLoss(t *testing.T, pauseBefore int) *lastSeqStream {
	t.Helper()
	c := newLastSeqStream(t, StreamConfig{})
	for i, subj := range []string{"b", "a", "b", "a", "b", "b", "b"} {
		seq := i + 1
		if seq == pauseBefore {
			time.Sleep(500 * time.Millisecond)
		}
		c.storeWithTTL(subj, _EMPTY_)
		if seq == 2 || seq == 5 || seq == 7 {
			c.beginBlock()
		}
	}
	c.eraseOnDisk(2)
	_, err := c.fs.LoadMsg(1, nil)
	require_NoError(t, err)
	c.waitForMsgs(6)
	c.requireKnown("a", 4)
	return c
}

// A write that names the last sequence of its subject waits for no old block, no matter how long the subject was quiet.
// Every other write of the stream would have to wait for that block as well.
func TestJetStreamExpectedLastSeqPerSubjectReadsNoBlock(t *testing.T) {
	const quiet = 300
	c := newLastSeqStream(t, StreamConfig{})
	blocks := make([][]string, 0, quiet)
	last := make([]uint64, quiet)
	for i := range quiet {
		blocks = append(blocks, []string{"busy", fmt.Sprintf("quiet%d", i), "busy"})
		last[i] = uint64(3*i + 2)
	}
	c.store(blocks...)
	require_True(t, c.fs.numMsgBlocks() > quiet)
	write := func() uint64 {
		t.Helper()
		before := c.fs.cacheLoads()
		for i := range quiet {
			seq, err := c.publish(fmt.Sprintf("quiet%d", i), last[i])
			require_NoError(t, err)
			last[i] = seq
			c.beginBlock()
		}
		return c.fs.cacheLoads() - before
	}
	c.forgetBlocks()
	require_Equal(t, write(), 0)

	// The numbers aren't on disk, so the first look at each subject after a start reads its block. The next one doesn't.
	// The start itself has read the blocks for their message IDs, as they are that new.
	c.restart()
	c.forgetBlocks()
	loads := c.fs.cacheLoads()
	for i := range quiet {
		seq, err := c.fs.LoadLastSeq(fmt.Sprintf("kv.quiet%d", i))
		require_NoError(t, err)
		require_Equal(t, seq, last[i])
	}
	require_Equal(t, c.fs.cacheLoads()-loads, quiet)
	c.forgetBlocks()
	require_Equal(t, write(), 0)
}

// The store keeps the last sequence of each subject in memory. A write that expects one that is no longer the last must
// be refused, whatever it was that moved it, or it would overwrite what its sender has not seen.
func TestJetStreamExpectedLastSeqPerSubjectAfter(t *testing.T) {
	for _, test := range []struct {
		name string
		run  func(t *testing.T)
	}{
		{"LaterWrite", func(t *testing.T) {
			c := newLastSeqStream(t, StreamConfig{})
			c.store([]string{"a", "b"}, []string{"a"})
			c.requireKnown("a", 3)
			c.requireMoved("a", 1, 3)
		}},
		{"Remove", func(t *testing.T) {
			c := newLastSeqStream(t, StreamConfig{})
			c.store([]string{"b", "a", "b", "a", "b"})
			c.requireKnown("a", 4)
			_, err := c.mset.removeMsg(4)
			require_NoError(t, err)
			c.requireMoved("a", 4, 2)
		}},
		{"Erase", func(t *testing.T) {
			c := newLastSeqStream(t, StreamConfig{})
			c.store([]string{"b", "a", "b", "a", "b"})
			c.requireKnown("a", 4)
			_, err := c.mset.eraseMsg(4)
			require_NoError(t, err)
			c.requireMoved("a", 4, 2)
		}},
		{"MaxAge", func(t *testing.T) {
			c := newLastSeqStream(t, StreamConfig{MaxAge: time.Second, AllowMsgTTL: true})
			c.storeWithTTL("a", "never")
			c.storeWithTTL("b", "never")
			c.storeWithTTL("a", _EMPTY_)
			c.storeWithTTL("b", "never")
			c.requireKnown("a", 3)
			c.waitForMsgs(3)
			c.requireMoved("a", 3, 1)
		}},
		{"MessageTTL", func(t *testing.T) {
			c := newLastSeqStream(t, StreamConfig{AllowMsgTTL: true})
			c.storeWithTTL("a", _EMPTY_)
			c.storeWithTTL("b", _EMPTY_)
			c.storeWithTTL("a", "1s")
			c.storeWithTTL("b", _EMPTY_)
			c.requireKnown("a", 3)
			c.waitForMsgs(3)
			c.requireMoved("a", 3, 1)
		}},
		{"DeleteMarker", func(t *testing.T) {
			c := newLastSeqStream(t, StreamConfig{AllowMsgTTL: true, SubjectDeleteMarkerTTL: time.Second})
			c.storeWithTTL("b", _EMPTY_)
			c.storeWithTTL("a", "1s")
			c.storeWithTTL("b", _EMPTY_)
			// The marker replaces the message, and goes itself after a while.
			checkFor(t, 10*time.Second, 5*time.Millisecond, func() error {
				if seq, err := c.fs.LoadLastSeq("kv.a"); err != nil || seq != 4 {
					return fmt.Errorf("no delete marker: last sequence %d, %v", seq, err)
				}
				return nil
			})
			c.requireRefused("a", 2, 4)
			c.storeWithTTL("b", _EMPTY_)
			c.requireKnown("a", 4)
			c.waitForMsgs(3)
			c.requireMoved("a", 4, 0)
		}},
		{"MaxMsgsPerSubject", func(t *testing.T) {
			c := newLastSeqStream(t, StreamConfig{MaxMsgsPer: 2})
			c.store([]string{"a", "a", "b"}, []string{"a"})
			c.waitForMsgs(3)
			// The limit takes the oldest message, so the last one is still known.
			c.requireKnown("a", 4)
			c.requireMoved("a", 2, 4)
		}},
		{"DeletedRange", func(t *testing.T) {
			c := newLastSeqStream(t, StreamConfig{})
			c.store([]string{"a"}, []string{"b", "a", "b"}, []string{"b"})
			c.requireKnown("a", 3)
			require_NoError(t, c.fs.SyncDeleted(DeleteBlocks{&DeleteRange{First: 2, Num: 3}}))
			c.requireMoved("a", 3, 1)
		}},
		{"MaxMsgs", func(t *testing.T) {
			c := newLastSeqStreamAfterLoss(t, 0)
			cfg := c.mset.config()
			cfg.MaxMsgs = 1
			require_NoError(t, c.mset.update(&cfg))
			c.waitForMsgs(1)
			c.requireMoved("a", 4, 0)
		}},
		{"PurgeSubject", func(t *testing.T) {
			c := newLastSeqStreamAfterLoss(t, 0)
			_, err := c.mset.purge(&JSApiStreamPurgeRequest{Subject: "kv.a"})
			require_NoError(t, err)
			c.requireMoved("a", 4, 0)
		}},
		{"PurgeSubjectUpToSequence", func(t *testing.T) {
			c := newLastSeqStreamAfterLoss(t, 0)
			_, err := c.mset.purge(&JSApiStreamPurgeRequest{Subject: "kv.a", Sequence: 5})
			require_NoError(t, err)
			c.requireMoved("a", 4, 0)
		}},
		{"PurgeSubjectButKeep", func(t *testing.T) {
			c := newLastSeqStream(t, StreamConfig{})
			c.store([]string{"a", "a", "b"})
			// The purge of the stream would look the subject up again.
			_, err := c.fs.PurgeEx("kv.a", 0, 1)
			require_NoError(t, err)
			c.requireKnown("a", 2)
			c.requireMoved("a", 1, 2)
		}},
		{"PurgeUpToSequenceBlock", func(t *testing.T) {
			c := newLastSeqStreamAfterLoss(t, 0)
			_, err := c.mset.purge(&JSApiStreamPurgeRequest{Sequence: 6})
			require_NoError(t, err)
			c.requireMoved("a", 4, 0)
		}},
		{"PurgeUpToSequenceWithinBlock", func(t *testing.T) {
			c := newLastSeqStreamAfterLoss(t, 0)
			_, err := c.mset.purge(&JSApiStreamPurgeRequest{Sequence: 5})
			require_NoError(t, err)
			c.requireMoved("a", 4, 0)
		}},
		{"Purge", func(t *testing.T) {
			c := newLastSeqStream(t, StreamConfig{})
			c.store([]string{"b", "a", "b"})
			c.requireKnown("a", 2)
			_, err := c.mset.purge(nil)
			require_NoError(t, err)
			c.requireMoved("a", 2, 0)
		}},
		{"ExpiredOnStartBlock", func(t *testing.T) { testLastSeqExpiredOnStart(t, 6) }},
		{"ExpiredOnStartWithinBlock", func(t *testing.T) { testLastSeqExpiredOnStart(t, 5) }},
		{"Truncate", func(t *testing.T) {
			c := newLastSeqStream(t, StreamConfig{})
			c.store([]string{"b", "a"}, []string{"b", "a", "b"})
			c.requireKnown("a", 4)
			require_NoError(t, c.mset.prepareForWALReplay(&StreamReplicatedState{LastSeq: 3}))
			// Another subject gets the sequence.
			c.store([]string{"b", "b"})
			c.requireMoved("a", 4, 2)
		}},
		{"TruncateAll", func(t *testing.T) {
			c := newLastSeqStream(t, StreamConfig{})
			c.store([]string{"b", "a", "b"})
			c.requireKnown("a", 2)
			require_NoError(t, c.mset.prepareForWALReplay(nil))
			c.store([]string{"b", "b", "b"})
			c.requireMoved("a", 2, 0)
		}},
		{"TruncateReadsIndexAgain", func(t *testing.T) {
			c := newLastSeqStream(t, StreamConfig{})
			c.store([]string{"c", "b"}, []string{"b", "c", "b"}, []string{"b", "b"})
			c.store([]string{"a", "a", "a", "b"})
			c.store([]string{"b", "b"})
			c.requireKnown("c", 4)
			// The truncate meets a block that has lost a message. It can't tell what goes, and goes over all blocks.
			c.eraseOnDisk(4)
			_, err := c.fs.LoadMsg(3, nil)
			require_NoError(t, err)
			c.eraseOnDisk(13)
			// Without its last message the block of "a" doesn't know the last sequence before it looks again.
			_, err = c.fs.LoadLastMsg("kv.a", nil)
			require_NoError(t, err)
			_, err = c.mset.removeMsg(10)
			require_NoError(t, err)
			require_NoError(t, c.mset.prepareForWALReplay(&StreamReplicatedState{LastSeq: 12}))
			c.requireMoved("c", 4, 1)
			c.requireMoved("a", 10, 9)
		}},
		{"KillAfterRemove", func(t *testing.T) {
			c := newLastSeqStream(t, StreamConfig{})
			c.store([]string{"b", "a", "b", "a", "b"})
			require_NoError(t, c.fs.forceWriteFullState())
			_, err := c.mset.removeMsg(4)
			require_NoError(t, err)
			c.kill()
			c.requireMoved("a", 4, 2)
		}},
		{"KillAfterWrite", func(t *testing.T) {
			c := newLastSeqStream(t, StreamConfig{})
			c.store([]string{"b", "a"})
			require_NoError(t, c.fs.forceWriteFullState())
			c.store([]string{"b", "a", "b"})
			c.kill()
			c.requireMoved("a", 2, 4)
		}},
		{"Start", func(t *testing.T) {
			c := newLastSeqStream(t, StreamConfig{})
			c.store([]string{"b", "a"}, []string{"b", "a", "b"})
			c.restart()
			c.requireKnown("a", 0)
			c.requireRefused("a", 2, 4)
			c.requireKnown("a", 4)
			_, err := c.mset.removeMsg(4)
			require_NoError(t, err)
			c.requireMoved("a", 4, 2)
		}},
		{"BlockLostMessage", func(t *testing.T) {
			c := newLastSeqStream(t, StreamConfig{})
			c.store([]string{"b", "a"}, []string{"b", "a", "b"}, []string{"b"})
			c.requireKnown("a", 4)
			c.eraseOnDisk(4)
			_, err := c.fs.LoadMsg(3, nil)
			require_NoError(t, err)
			c.requireMoved("a", 4, 2)
		}},
		{"BlockWithoutRecord", func(t *testing.T) {
			c := newLastSeqStream(t, StreamConfig{})
			c.store([]string{"b", "a"}, []string{"b", "a", "b"}, []string{"b"})
			c.requireKnown("a", 4)
			c.change(4, func(_ *msgBlock, buf []byte, start, end int) []byte { return slices.Delete(buf, start, end) })
			_, err := c.fs.LoadMsg(3, nil)
			require_NoError(t, err)
			c.requireMoved("a", 4, 2)
		}},
		{"BlockFileGone", func(t *testing.T) {
			c := newLastSeqStream(t, StreamConfig{})
			c.store([]string{"b", "a"}, []string{"b", "a", "b"}, []string{"b"})
			c.requireKnown("a", 4)
			c.forgetBlocks()
			require_NoError(t, os.Remove(filepath.Join(c.fs.fcfg.StoreDir, msgDir, fmt.Sprintf(blkScan, 2))))
			_, err := c.fs.LoadMsg(3, nil)
			require_Error(t, err)
			c.waitForMsgs(3)
			c.requireMoved("a", 4, 2)
		}},
		{"LostTail", func(t *testing.T) {
			c := newLastSeqStream(t, StreamConfig{})
			c.store([]string{"b", "a"})
			c.storeWithTTL("b", _EMPTY_)
			c.storeWithTTL("a", _EMPTY_)
			c.requireKnown("a", 4)
			c.change(4, func(_ *msgBlock, buf []byte, start, end int) []byte { return buf[:end-1] })
			_, err := c.fs.LoadMsg(3, nil)
			require_NoError(t, err)
			c.waitForMsgs(3)
			// The stream goes on from where the store ends now. Another subject gets the sequence, in another block.
			c.store(nil, []string{"b", "b"})
			c.requireMoved("a", 4, 2)
		}},
		{"SnapshotCheck", func(t *testing.T) {
			c := newLastSeqStream(t, StreamConfig{})
			c.store([]string{"b", "a"}, []string{"b", "a", "b"}, []string{"b"})
			c.requireKnown("a", 4)
			c.eraseOnDisk(4)
			sr, err := c.fs.Snapshot(5*time.Second, true, false)
			require_NoError(t, err)
			_, err = io.Copy(io.Discard, sr.Reader)
			require_NoError(t, err)
			c.requireMoved("a", 4, 2)
		}},
		{"SkewedIndex", func(t *testing.T) {
			c := newLastSeqStream(t, StreamConfig{})
			c.store([]string{"b", "a"}, []string{"b", "a", "b"}, []string{"b"})
			c.requireKnown("a", 4)
			c.eraseOnDisk(4)
			_, err := c.fs.LoadMsg(3, nil)
			require_NoError(t, err)
			c.waitForMsgs(5)
			cfg := c.mset.config()
			cfg.MaxMsgsPer = 10
			require_NoError(t, c.mset.update(&cfg))
			c.requireMoved("a", 4, 2)
		}},
	} {
		t.Run(test.name, test.run)
	}
}

// testLastSeqExpiredOnStart lets the messages before next expire as they do when the store starts.
func testLastSeqExpiredOnStart(t *testing.T, next int) {
	c := newLastSeqStreamAfterLoss(t, next)
	gone, err := c.fs.LoadMsg(uint64(next-1), nil)
	require_NoError(t, err)
	kept, err := c.fs.LoadMsg(uint64(next), nil)
	require_NoError(t, err)

	c.fs.mu.Lock()
	c.fs.cfg.MaxAge = time.Since(time.Unix(0, gone.ts+(kept.ts-gone.ts)/2))
	err = c.fs.expireMsgsOnRecover()
	c.fs.cfg.MaxAge = 0
	first := c.fs.state.FirstSeq
	c.fs.mu.Unlock()
	require_NoError(t, err)
	require_Equal(t, first, uint64(next))
	c.requireMoved("a", 4, 0)
}

// The read of the last message can be the first one to find out that its block has lost it.
func TestFileStoreLoadLastMsgFindsLostMessage(t *testing.T) {
	c := newLastSeqStream(t, StreamConfig{})
	c.store([]string{"b", "a"}, []string{"b", "a", "b"}, []string{"b"})
	c.requireKnown("a", 4)
	c.eraseOnDisk(4)
	sm, err := c.fs.LoadLastMsg("kv.a", nil)
	require_NoError(t, err)
	require_Equal(t, sm.seq, 2)
	c.requireMoved("a", 4, 2)
}

// A block's subject info from before a loss doesn't bring back what the block has lost.
func TestFileStoreLastSeqNotFromSubjectInfoBeforeLoss(t *testing.T) {
	c := newLastSeqStream(t, StreamConfig{})
	c.store([]string{"b", "a"}, []string{"b", "a", "b"}, []string{"b", "b"})
	c.requireKnown("a", 4)
	c.fs.mu.RLock()
	mb := c.fs.selectMsgBlock(4)
	c.fs.mu.RUnlock()

	// The record goes missing while the info stays in memory.
	c.change(4, func(_ *msgBlock, buf []byte, start, end int) []byte {
		return append(buf[:start:start], buf[end:]...)
	})
	mb.mu.Lock()
	mb.fss = mb.fss.Empty()
	mb.fss.Insert([]byte("kv.a"), SimpleState{Msgs: 1, First: 4, Last: 4})
	mb.fss.Insert([]byte("kv.b"), SimpleState{Msgs: 2, First: 3, Last: 5})
	mb.mu.Unlock()
	_, err := c.fs.LoadMsg(3, nil)
	require_NoError(t, err)

	c.fs.mu.Lock()
	err = c.fs.resetGlobalPerSubjectInfo()
	c.fs.mu.Unlock()
	require_NoError(t, err)
	c.requireMoved("a", 4, 2)
}

// Lookups fill in the last sequence of a subject while messages of the same subject come and go.
func TestFileStoreLastSeqWithConcurrentRemovals(t *testing.T) {
	fcfg := FileStoreConfig{StoreDir: t.TempDir(), BlockSize: 1024}
	cfg := StreamConfig{Name: "KV", Subjects: []string{"kv.*"}, Storage: FileStorage}
	fs, err := newFileStore(fcfg, cfg)
	require_NoError(t, err)
	defer func() { fs.Stop() }()

	const owners, subjects, rounds = 4, 6, 1500
	subj := func(owner, i int) string { return fmt.Sprintf("kv.%d-%d", owner, i) }
	var done atomic.Bool
	var others, writers sync.WaitGroup
	var purge sync.Mutex
	other := func(op func()) {
		others.Add(1)
		go func() {
			defer others.Done()
			for !done.Load() {
				op()
			}
		}()
	}
	for range 2 {
		other(func() {
			_, err := fs.LoadLastSeq(subj(rand.IntN(owners), rand.IntN(subjects)))
			if err != nil && !errors.Is(err, ErrStoreMsgNotFound) {
				t.Errorf("lookup: %v", err)
				done.Store(true)
			}
		})
	}
	other(func() {
		fs.mu.RLock()
		blks := slices.Clone(fs.blks)
		fs.mu.RUnlock()
		for _, mb := range blks[:len(blks)-1] {
			mb.mu.Lock()
			if mb.pendingWriteSizeLocked() == 0 {
				mb.fss = nil
				mb.clearCacheAndOffset()
			}
			mb.mu.Unlock()
		}
		time.Sleep(time.Millisecond)
	})
	other(func() {
		fs.syncBlocks()
		time.Sleep(5 * time.Millisecond)
	})

	// Only one goroutine writes to and removes from a subject, so it knows what is left there.
	left := make([][subjects][]uint64, owners)
	for o := range owners {
		writers.Add(1)
		go func() {
			defer writers.Done()
			for range rounds {
				i := rand.IntN(subjects)
				seqs, err := left[o][i], error(nil)
				switch op := rand.IntN(10); {
				case op < 5 || len(seqs) == 0:
					var seq uint64
					seq, _, err = fs.StoreMsg(subj(o, i), nil, []byte("value"), 0)
					seqs = append(seqs, seq)
				case op < 8:
					_, err = fs.RemoveMsg(seqs[len(seqs)-1])
					seqs = seqs[:len(seqs)-1]
				case op < 9:
					_, err = fs.RemoveMsg(seqs[0])
					seqs = seqs[1:]
				default:
					// The stream runs one purge at a time.
					purge.Lock()
					_, err = fs.PurgeEx(subj(o, i), 0, 1)
					purge.Unlock()
					seqs = seqs[len(seqs)-1:]
				}
				if err != nil {
					t.Errorf("change: %v", err)
					return
				}
				left[o][i] = seqs
				var want uint64
				if len(seqs) > 0 {
					want = seqs[len(seqs)-1]
				}
				if seq, err := fs.LoadLastSeq(subj(o, i)); seq != want || (err != nil && want > 0) {
					t.Errorf("last sequence of %s: got %d (%v), want %d", subj(o, i), seq, err, want)
					return
				}
			}
		}()
	}
	writers.Wait()
	done.Store(true)
	others.Wait()

	check := func() {
		t.Helper()
		for o := range owners {
			for i, seqs := range left[o] {
				seq, err := fs.LoadLastSeq(subj(o, i))
				if len(seqs) == 0 {
					require_Error(t, err, ErrStoreMsgNotFound)
					continue
				}
				require_NoError(t, err)
				require_Equal(t, seq, seqs[len(seqs)-1])
			}
		}
	}
	check()
	require_NoError(t, fs.Stop())
	fs, err = newFileStore(fcfg, cfg)
	require_NoError(t, err)
	check()
}
