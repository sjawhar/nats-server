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
	"archive/tar"
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/klauspost/compress/s2"
	"github.com/minio/highwayhash"
	"github.com/nats-io/nats.go"
)

// withoutTempFiles leaves out the files that a store writes before it renames them. A start ignores them.
type withoutTempFiles struct{ fs.FS }

func (f withoutTempFiles) ReadDir(name string) ([]fs.DirEntry, error) {
	entries, err := fs.ReadDir(f.FS, name)
	return slices.DeleteFunc(entries, func(e fs.DirEntry) bool { return strings.HasSuffix(e.Name(), blkTmpSuffix) }), err
}

// copyRunningStore copies what the files of a running store hold now, as after a kill, and returns the new directory.
// The store may replace a block by its compressed form meanwhile. Either form has the same messages and checksum.
func copyRunningStore(t *testing.T, dir string) string {
	t.Helper()
	var left string
	// A purge deletes the old blocks after it has ended, so one can go while we copy.
	checkFor(t, 5*time.Second, 10*time.Millisecond, func() error {
		left = filepath.Join(t.TempDir(), JetStreamStoreDir)
		return os.CopyFS(left, withoutTempFiles{os.DirFS(dir)})
	})
	return left
}

// lastSeqStream is a stream whose writes name the last sequence of their subject.
type lastSeqStream struct {
	t    *testing.T
	s    *Server
	nc   *nats.Conn
	js   nats.JetStreamContext
	mset *stream
	fs   *fileStore
	end  lastSeqEnd
}

const lastSeqDuplicates = 100 * time.Millisecond

// lastSeqEnd is what happens to the server between a change of a stream and the next write to it.
type lastSeqEnd int

const (
	runsOn lastSeqEnd = iota
	stops
	// The server is killed, and index.db is from before the change.
	isKilled
	// The same, and before that the blocks have been rewritten without what they no longer hold.
	compactsAndIsKilled
)

func newLastSeqStream(t *testing.T, cfg StreamConfig) *lastSeqStream {
	t.Helper()
	cfg.Name, cfg.Subjects, cfg.Storage = "KV", []string{"kv.*"}, FileStorage
	// A start reads the messages of this time for their IDs, and could notice a loss then.
	cfg.Duplicates = lastSeqDuplicates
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
	c.stop()
	c.start(sd)
}

func (c *lastSeqStream) stop() {
	c.nc.Close()
	c.s.Shutdown()
}

func (c *lastSeqStream) start(sd string) {
	c.t.Helper()
	c.s = RunJetStreamServerOnPort(-1, sd)
	c.connect()
	c.lookup()
}

// kill starts the server again on what its files hold now, before it has stopped.
func (c *lastSeqStream) kill() {
	c.t.Helper()
	left := copyRunningStore(c.t, c.s.JetStreamConfig().StoreDir)
	c.stop()
	c.start(left)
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

// saveIndex fails unless the store has seq in memory as the last sequence of the subject. If the server doesn't run on,
// index.db gets it as well. No block is the last one after that, so each can be rewritten.
func (c *lastSeqStream) saveIndex(subj string, seq uint64) {
	c.t.Helper()
	c.requireKnown(subj, seq)
	if c.end == runsOn {
		return
	}
	c.beginBlock()
	require_NoError(c.t, c.fs.forceWriteFullState())
	require_Equal(c.t, savedLastSeq(c.t, c.fs, "kv."+subj), seq)
}

// compactBlocks rewrites each block but the last without what it no longer holds.
func (c *lastSeqStream) compactBlocks() {
	c.t.Helper()
	c.fs.mu.Lock()
	defer c.fs.mu.Unlock()
	for _, mb := range c.fs.blks[:len(c.fs.blks)-1] {
		mb.mu.Lock()
		err := mb.compact()
		mb.mu.Unlock()
		require_NoError(c.t, err)
	}
}

// requireLast fails unless last is the subject's last sequence after what happens to the server, and old isn't. A kill
// can bring back what a limit has removed, as that leaves no trace in the files. Then the store must name what it holds.
func (c *lastSeqStream) requireLast(subj string, old, last uint64) {
	c.t.Helper()
	if c.end != runsOn {
		time.Sleep(2 * lastSeqDuplicates)
	}
	switch c.end {
	case stops:
		c.restart()
	case isKilled, compactsAndIsKilled:
		if c.end == compactsAndIsKilled {
			c.compactBlocks()
		}
		c.kill()
		named, held := lastSeqs(c.t, c.fs, "kv."+subj)
		require_Equal(c.t, named, held)
		if c.end == compactsAndIsKilled {
			require_Equal(c.t, held, last)
		}
		return
	}
	c.requireMoved(subj, old, last)
}

// lastSeqs returns the subject's last sequence as a write gets it, and as the messages in the blocks tell it.
func lastSeqs(t *testing.T, fs *fileStore, subj string) (named, held uint64) {
	t.Helper()
	fs.mu.RLock()
	defer fs.mu.RUnlock()
	_, named, err := fs.lastSeqLocked(subj)
	if err != ErrStoreMsgNotFound {
		require_NoError(t, err)
	}
	for _, mb := range fs.blks {
		mb.mu.Lock()
		if mb.pendingWriteSizeLocked() == 0 {
			mb.fss = nil
			mb.clearCacheAndOffset()
		}
		_, _, l, err := mb.filteredPendingLocked(subj, false, atomic.LoadUint64(&mb.first.seq))
		mb.mu.Unlock()
		require_NoError(t, err)
		held = max(held, l)
	}
	return named, held
}

// savedLastSeq returns the last sequence that index.db has for the subject, or zero if it has none.
func savedLastSeq(t *testing.T, fs *fileStore, subj string) uint64 {
	t.Helper()
	var last uint64
	editIndex(t, fs, func(s string, first, lblk uint64) uint64 {
		if saved := lblk >> savedLastShift; s == subj && saved > 0 {
			last = first + saved - 1
		}
		return lblk
	})
	return last
}

// editIndex lets edit change what index.db has for the last block of each subject. edit gets the stream's first sequence
// as well.
func editIndex(t *testing.T, fs *fileStore, edit func(subj string, first, lblk uint64) uint64) {
	t.Helper()
	fn := filepath.Join(fs.fcfg.StoreDir, msgDir, streamStreamStateFile)
	buf, err := os.ReadFile(fn)
	require_NoError(t, err)
	require_Equal(t, buf[1], 4)
	buf = buf[:len(buf)-highwayhash.Size64]
	bi := hdrLen
	readU64 := func() uint64 {
		v, n := binary.Uvarint(buf[bi:])
		require_True(t, n > 0)
		bi += n
		return v
	}
	readU64() // Messages.
	readU64() // Bytes.
	first := readU64()
	readU64() // Time of the first message.
	readU64() // Last sequence.
	readU64() // Time of the last message.
	subjects := readU64()
	out := slices.Clone(buf[:bi])
	for range subjects {
		start := bi
		n := int(readU64())
		subj := string(buf[bi : bi+n])
		bi += n
		readU64() // Messages.
		readU64() // First block.
		out = append(out, buf[start:bi]...)
		out = binary.AppendUvarint(out, edit(subj, first, readU64()))
	}
	out = append(out, buf[bi:]...)
	key := sha256.Sum256([]byte(fs.cfg.Name))
	hh, err := highwayhash.NewDigest64(key[:])
	require_NoError(t, err)
	hh.Write(out)
	require_NoError(t, os.WriteFile(fn, hh.Sum(out), defaultFilePerms))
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

	c.restart()
	c.forgetBlocks()
	require_Equal(t, write(), 0)

	// index.db can come from a version that doesn't write the numbers. Then the first look at each subject after the start
	// reads its block. The next one doesn't.
	sd := c.s.JetStreamConfig().StoreDir
	c.stop()
	editIndex(t, c.fs, func(_ string, _, lblk uint64) uint64 { return lblk & (1<<savedLastShift - 1) })
	c.start(sd)
	c.requireKnown("quiet0", 0)
	c.forgetBlocks()
	loads := c.fs.cacheLoads()
	for range 2 {
		for i := range quiet {
			seq, err := c.fs.LoadLastSeq(fmt.Sprintf("kv.quiet%d", i))
			require_NoError(t, err)
			require_Equal(t, seq, last[i])
		}
		require_Equal(t, c.fs.cacheLoads()-loads, quiet)
		c.forgetBlocks()
	}
	require_Equal(t, write(), 0)
}

// index.db has a subject's last sequence only if the store knows it. If not, the start doesn't make one up, and the
// first write after it reads the block, once.
func TestJetStreamExpectedLastSeqPerSubjectUnknownAfterStart(t *testing.T) {
	c := newLastSeqStream(t, StreamConfig{})
	c.store([]string{"b", "a", "b", "a", "b"}, []string{"b"})
	_, err := c.mset.removeMsg(4)
	require_NoError(t, err)
	c.requireKnown("a", 0)
	c.restart()
	require_Equal(t, savedLastSeq(t, c.fs, "kv.a"), 0)
	require_Equal(t, savedLastSeq(t, c.fs, "kv.b"), 6)
	c.requireKnown("a", 0)
	c.forgetBlocks()
	loads := c.fs.cacheLoads()
	c.requireRefused("a", 4, 2)
	require_Equal(t, c.fs.cacheLoads()-loads, 1)
	c.forgetBlocks()
	loads = c.fs.cacheLoads()
	c.requireRefused("a", 4, 2)
	require_Equal(t, c.fs.cacheLoads()-loads, 0)
}

// The store keeps the last sequence of each subject in memory. A write that expects one that is no longer the last must
// be refused, whatever it was that moved it, or it would overwrite what its sender has not seen.
func TestJetStreamExpectedLastSeqPerSubjectAfter(t *testing.T) {
	anyEnd := []lastSeqEnd{runsOn, stops, isKilled, compactsAndIsKilled}
	// A kill can come before index.db tells of a loss. Then the store has to find the loss again.
	noKill := []lastSeqEnd{runsOn, stops}
	// The test restarts the server itself.
	own := []lastSeqEnd{runsOn}
	for _, test := range []struct {
		name string
		ends []lastSeqEnd
		run  func(t *testing.T, end lastSeqEnd)
	}{
		{"LaterWrite", anyEnd, func(t *testing.T, end lastSeqEnd) {
			c := newLastSeqStream(t, StreamConfig{})
			c.end = end
			c.store([]string{"a", "b"})
			c.saveIndex("a", 1)
			c.store([]string{"a"})
			c.requireKnown("a", 3)
			c.requireLast("a", 1, 3)
		}},
		{"Remove", anyEnd, func(t *testing.T, end lastSeqEnd) {
			c := newLastSeqStream(t, StreamConfig{})
			c.end = end
			c.store([]string{"b", "a", "b", "a", "b"})
			c.saveIndex("a", 4)
			_, err := c.mset.removeMsg(4)
			require_NoError(t, err)
			c.requireLast("a", 4, 2)
		}},
		{"Erase", anyEnd, func(t *testing.T, end lastSeqEnd) {
			c := newLastSeqStream(t, StreamConfig{})
			c.end = end
			c.store([]string{"b", "a", "b", "a", "b"})
			c.saveIndex("a", 4)
			_, err := c.mset.eraseMsg(4)
			require_NoError(t, err)
			c.requireLast("a", 4, 2)
		}},
		{"MaxAge", anyEnd, func(t *testing.T, end lastSeqEnd) {
			c := newLastSeqStream(t, StreamConfig{MaxAge: time.Second, AllowMsgTTL: true})
			c.end = end
			c.storeWithTTL("a", "never")
			c.storeWithTTL("b", "never")
			c.storeWithTTL("a", _EMPTY_)
			c.storeWithTTL("b", "never")
			c.saveIndex("a", 3)
			c.waitForMsgs(3)
			// A start would remove the others as well, it doesn't look at their TTL.
			cfg := c.mset.config()
			cfg.MaxAge = 0
			require_NoError(t, c.mset.update(&cfg))
			c.requireLast("a", 3, 1)
		}},
		{"MessageTTL", anyEnd, func(t *testing.T, end lastSeqEnd) {
			c := newLastSeqStream(t, StreamConfig{AllowMsgTTL: true})
			c.end = end
			c.storeWithTTL("a", _EMPTY_)
			c.storeWithTTL("b", _EMPTY_)
			c.storeWithTTL("a", "1s")
			c.storeWithTTL("b", _EMPTY_)
			c.saveIndex("a", 3)
			c.waitForMsgs(3)
			c.requireLast("a", 3, 1)
		}},
		{"DeleteMarker", anyEnd, func(t *testing.T, end lastSeqEnd) {
			c := newLastSeqStream(t, StreamConfig{AllowMsgTTL: true, SubjectDeleteMarkerTTL: time.Second})
			c.end = end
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
			c.saveIndex("a", 4)
			c.waitForMsgs(3)
			c.requireLast("a", 4, 0)
		}},
		{"MaxMsgsPerSubject", anyEnd, func(t *testing.T, end lastSeqEnd) {
			c := newLastSeqStream(t, StreamConfig{MaxMsgsPer: 2})
			c.end = end
			c.store([]string{"a", "a", "b"}, []string{"a"})
			c.waitForMsgs(3)
			// The limit takes the oldest message, so the last one is still known.
			c.requireKnown("a", 4)
			c.requireLast("a", 2, 4)
		}},
		{"DeletedRange", anyEnd, func(t *testing.T, end lastSeqEnd) {
			c := newLastSeqStream(t, StreamConfig{})
			c.end = end
			c.store([]string{"a"}, []string{"b", "a", "b"}, []string{"b"})
			c.saveIndex("a", 3)
			require_NoError(t, c.fs.SyncDeleted(DeleteBlocks{&DeleteRange{First: 2, Num: 3}}))
			c.requireLast("a", 3, 1)
		}},
		{"DeletedRangeWithinBlock", anyEnd, func(t *testing.T, end lastSeqEnd) {
			c := newLastSeqStream(t, StreamConfig{})
			c.end = end
			c.store([]string{"a"}, []string{"b", "a", "b"}, []string{"b"})
			c.saveIndex("a", 3)
			require_NoError(t, c.fs.SyncDeleted(DeleteBlocks{&DeleteRange{First: 3, Num: 1}}))
			c.requireLast("a", 3, 1)
		}},
		{"MaxMsgs", anyEnd, func(t *testing.T, end lastSeqEnd) {
			c := newLastSeqStreamAfterLoss(t, 0)
			c.end = end
			c.saveIndex("a", 4)
			cfg := c.mset.config()
			cfg.MaxMsgs = 1
			require_NoError(t, c.mset.update(&cfg))
			c.waitForMsgs(1)
			c.requireLast("a", 4, 0)
		}},
		{"PurgeSubject", anyEnd, func(t *testing.T, end lastSeqEnd) {
			c := newLastSeqStreamAfterLoss(t, 0)
			c.end = end
			c.saveIndex("a", 4)
			_, err := c.mset.purge(&JSApiStreamPurgeRequest{Subject: "kv.a"})
			require_NoError(t, err)
			c.requireLast("a", 4, 0)
		}},
		{"PurgeSubjectUpToSequence", anyEnd, func(t *testing.T, end lastSeqEnd) {
			c := newLastSeqStreamAfterLoss(t, 0)
			c.end = end
			c.saveIndex("a", 4)
			_, err := c.mset.purge(&JSApiStreamPurgeRequest{Subject: "kv.a", Sequence: 5})
			require_NoError(t, err)
			c.requireLast("a", 4, 0)
		}},
		{"PurgeSubjectButKeep", anyEnd, func(t *testing.T, end lastSeqEnd) {
			c := newLastSeqStream(t, StreamConfig{})
			c.end = end
			c.store([]string{"a", "a", "b"})
			// The purge of the stream would look the subject up again.
			_, err := c.fs.PurgeEx("kv.a", 0, 1)
			require_NoError(t, err)
			c.requireKnown("a", 2)
			c.requireLast("a", 1, 2)
		}},
		{"PurgeUpToSequenceBlock", anyEnd, func(t *testing.T, end lastSeqEnd) {
			c := newLastSeqStreamAfterLoss(t, 0)
			c.end = end
			c.saveIndex("a", 4)
			_, err := c.mset.purge(&JSApiStreamPurgeRequest{Sequence: 6})
			require_NoError(t, err)
			c.requireLast("a", 4, 0)
		}},
		{"PurgeUpToSequenceWithinBlock", anyEnd, func(t *testing.T, end lastSeqEnd) {
			c := newLastSeqStreamAfterLoss(t, 0)
			c.end = end
			c.saveIndex("a", 4)
			_, err := c.mset.purge(&JSApiStreamPurgeRequest{Sequence: 5})
			require_NoError(t, err)
			c.requireLast("a", 4, 0)
		}},
		{"Purge", anyEnd, func(t *testing.T, end lastSeqEnd) {
			c := newLastSeqStream(t, StreamConfig{})
			c.end = end
			c.store([]string{"b", "a", "b"})
			c.saveIndex("a", 2)
			_, err := c.mset.purge(nil)
			require_NoError(t, err)
			c.requireLast("a", 2, 0)
		}},
		{"ExpiredOnStartBlock", anyEnd, func(t *testing.T, end lastSeqEnd) { testLastSeqExpiredOnStart(t, end, 6) }},
		{"ExpiredOnStartWithinBlock", anyEnd, func(t *testing.T, end lastSeqEnd) { testLastSeqExpiredOnStart(t, end, 5) }},
		{"Truncate", anyEnd, func(t *testing.T, end lastSeqEnd) {
			c := newLastSeqStream(t, StreamConfig{})
			c.end = end
			c.store([]string{"b", "a"}, []string{"b", "a", "b"})
			c.saveIndex("a", 4)
			require_NoError(t, c.mset.prepareForWALReplay(&StreamReplicatedState{LastSeq: 3}))
			// Another subject gets the sequence.
			c.store([]string{"b", "b"})
			c.requireLast("a", 4, 2)
		}},
		{"TruncateAll", anyEnd, func(t *testing.T, end lastSeqEnd) {
			c := newLastSeqStream(t, StreamConfig{})
			c.end = end
			c.store([]string{"b", "a", "b"})
			c.saveIndex("a", 2)
			require_NoError(t, c.mset.prepareForWALReplay(nil))
			c.store([]string{"b", "b", "b"})
			c.requireLast("a", 2, 0)
		}},
		{"TruncateReadsIndexAgain", noKill, func(t *testing.T, end lastSeqEnd) {
			c := newLastSeqStream(t, StreamConfig{})
			c.end = end
			c.store([]string{"c", "b"}, []string{"b", "c", "b"}, []string{"b", "b"})
			c.store([]string{"a", "a", "a", "b"})
			c.store([]string{"b", "b"})
			c.saveIndex("c", 4)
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
			c.requireLast("c", 4, 1)
			c.requireMoved("a", 10, 9)
		}},
		{"KillAfterWrite", own, func(t *testing.T, _ lastSeqEnd) {
			c := newLastSeqStream(t, StreamConfig{})
			c.store([]string{"b", "a"})
			require_NoError(t, c.fs.forceWriteFullState())
			c.store([]string{"b", "a", "b"})
			c.kill()
			c.requireMoved("a", 2, 4)
		}},
		{"Start", own, func(t *testing.T, _ lastSeqEnd) {
			c := newLastSeqStream(t, StreamConfig{})
			c.store([]string{"b", "a"}, []string{"b", "a", "b"})
			c.restart()
			c.requireKnown("a", 4)
			c.requireRefused("a", 2, 4)
			_, err := c.mset.removeMsg(4)
			require_NoError(t, err)
			c.requireMoved("a", 4, 2)
		}},
		{"BlockLostMessage", noKill, func(t *testing.T, end lastSeqEnd) {
			c := newLastSeqStream(t, StreamConfig{})
			c.end = end
			c.store([]string{"b", "a"}, []string{"b", "a", "b"}, []string{"b"})
			c.saveIndex("a", 4)
			c.eraseOnDisk(4)
			_, err := c.fs.LoadMsg(3, nil)
			require_NoError(t, err)
			c.requireLast("a", 4, 2)
		}},
		{"BlockWithoutRecord", noKill, func(t *testing.T, end lastSeqEnd) {
			c := newLastSeqStream(t, StreamConfig{})
			c.end = end
			c.store([]string{"b", "a"}, []string{"b", "a", "b"}, []string{"b"})
			c.saveIndex("a", 4)
			c.change(4, func(_ *msgBlock, buf []byte, start, end int) []byte { return slices.Delete(buf, start, end) })
			_, err := c.fs.LoadMsg(3, nil)
			require_NoError(t, err)
			c.requireLast("a", 4, 2)
		}},
		{"BlockFileGone", noKill, func(t *testing.T, end lastSeqEnd) {
			c := newLastSeqStream(t, StreamConfig{})
			c.end = end
			c.store([]string{"b", "a"}, []string{"b", "a", "b"}, []string{"b"})
			c.saveIndex("a", 4)
			c.forgetBlocks()
			require_NoError(t, os.Remove(filepath.Join(c.fs.fcfg.StoreDir, msgDir, fmt.Sprintf(blkScan, 2))))
			_, err := c.fs.LoadMsg(3, nil)
			require_Error(t, err)
			c.waitForMsgs(3)
			c.requireLast("a", 4, 2)
		}},
		{"LostTail", noKill, func(t *testing.T, end lastSeqEnd) {
			c := newLastSeqStream(t, StreamConfig{})
			c.end = end
			c.store([]string{"b", "a"})
			c.storeWithTTL("b", _EMPTY_)
			c.storeWithTTL("a", _EMPTY_)
			c.saveIndex("a", 4)
			c.change(4, func(_ *msgBlock, buf []byte, start, end int) []byte { return buf[:end-1] })
			_, err := c.fs.LoadMsg(3, nil)
			require_NoError(t, err)
			c.waitForMsgs(3)
			// The stream goes on from where the store ends now. Another subject gets the sequence, in another block.
			c.store(nil, []string{"b", "b"})
			c.requireLast("a", 4, 2)
		}},
		{"SnapshotCheck", noKill, func(t *testing.T, end lastSeqEnd) {
			c := newLastSeqStream(t, StreamConfig{})
			c.end = end
			c.store([]string{"b", "a"}, []string{"b", "a", "b"}, []string{"b"})
			c.saveIndex("a", 4)
			c.eraseOnDisk(4)
			sr, err := c.fs.Snapshot(5*time.Second, true, false)
			require_NoError(t, err)
			_, err = io.Copy(io.Discard, sr.Reader)
			require_NoError(t, err)
			c.requireLast("a", 4, 2)
		}},
		{"SkewedIndex", noKill, func(t *testing.T, end lastSeqEnd) {
			c := newLastSeqStream(t, StreamConfig{})
			c.end = end
			c.store([]string{"b", "a"}, []string{"b", "a", "b"}, []string{"b"})
			c.saveIndex("a", 4)
			c.eraseOnDisk(4)
			_, err := c.fs.LoadMsg(3, nil)
			require_NoError(t, err)
			c.waitForMsgs(5)
			cfg := c.mset.config()
			cfg.MaxMsgsPer = 10
			require_NoError(t, c.mset.update(&cfg))
			c.requireLast("a", 4, 2)
		}},
	} {
		for _, end := range test.ends {
			name := test.name + []string{_EMPTY_, "ThenStop", "ThenKill", "ThenCompactAndKill"}[end]
			t.Run(name, func(t *testing.T) { test.run(t, end) })
		}
	}
}

// If a block loses its subject's last message and the server is killed before index.db is written again, the start brings
// back the old number. The first read of the subject finds the loss, and no write can name that number after it.
func TestJetStreamExpectedLastSeqPerSubjectReadAfterLossAndKill(t *testing.T) {
	for _, test := range []struct {
		name string
		lose func(c *lastSeqStream)
	}{
		{"BlockLostMessage", func(c *lastSeqStream) { c.eraseOnDisk(4) }},
		{"BlockWithoutRecord", func(c *lastSeqStream) {
			c.change(4, func(_ *msgBlock, buf []byte, start, end int) []byte { return slices.Delete(buf, start, end) })
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := newLastSeqStream(t, StreamConfig{MaxMsgsPer: 5})
			c.end = isKilled
			c.store([]string{"b", "a"}, []string{"b", "a", "b"}, []string{"b"})
			c.saveIndex("a", 4)
			test.lose(c)
			_, err := c.fs.LoadMsg(3, nil)
			require_NoError(t, err)
			seq, err := c.fs.LoadLastSeq("kv.a")
			require_NoError(t, err)
			require_Equal(t, seq, 2)

			time.Sleep(2 * lastSeqDuplicates)
			c.kill()
			seq, err = c.fs.LoadLastSeq("kv.a")
			require_NoError(t, err)
			require_Equal(t, seq, 4)
			m, err := c.js.GetLastMsg("KV", "kv.a")
			require_NoError(t, err)
			require_Equal(t, m.Sequence, 2)
			c.requireMoved("a", 4, 2)
		})
	}
}

// testLastSeqExpiredOnStart lets the messages before next expire as they do when the store starts.
func testLastSeqExpiredOnStart(t *testing.T, end lastSeqEnd, next int) {
	c := newLastSeqStreamAfterLoss(t, next)
	c.end = end
	c.saveIndex("a", 4)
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
	c.requireLast("a", 4, 0)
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

// lastSeqStore is a store whose blocks the test begins itself.
type lastSeqStore struct {
	t       *testing.T
	fs      *fileStore
	cfg     StreamConfig
	fcfg    FileStoreConfig
	created time.Time
}

func newLastSeqStore(t *testing.T, fcfg FileStoreConfig, cfg StreamConfig) *lastSeqStore {
	t.Helper()
	cfg.Name, cfg.Subjects, cfg.Storage = "KV", []string{"kv.*"}, FileStorage
	fcfg.StoreDir = t.TempDir()
	c := &lastSeqStore{t: t, cfg: cfg, fcfg: fcfg, created: time.Now()}
	c.open()
	t.Cleanup(func() { c.fs.Stop() })
	return c
}

func (c *lastSeqStore) open() {
	c.t.Helper()
	fs, err := newFileStoreWithCreated(c.fcfg, c.cfg, c.created, prf(&c.fcfg), nil)
	require_NoError(c.t, err)
	c.fs = fs
}

// restart stops the store and opens it again on the same files.
func (c *lastSeqStore) restart() {
	c.t.Helper()
	require_NoError(c.t, c.fs.Stop())
	c.open()
}

// openLeft opens another store on what the files hold now, as after a kill.
func (c *lastSeqStore) openLeft() *lastSeqStore {
	c.t.Helper()
	left := &lastSeqStore{t: c.t, cfg: c.cfg, fcfg: c.fcfg, created: c.created}
	left.fcfg.StoreDir = copyRunningStore(c.t, c.fcfg.StoreDir)
	left.open()
	c.t.Cleanup(func() { left.fs.Stop() })
	return left
}

// store stores a message for each subject, and lets the next one after each group begin a new block.
func (c *lastSeqStore) store(blocks ...[]string) {
	c.t.Helper()
	for _, subjs := range blocks {
		for _, subj := range subjs {
			_, _, err := c.fs.StoreMsg("kv."+subj, nil, make([]byte, 100), 0)
			require_NoError(c.t, err)
		}
		c.fs.mu.Lock()
		_, err := c.fs.newMsgBlockForWrite()
		c.fs.mu.Unlock()
		require_NoError(c.t, err)
	}
}

func (c *lastSeqStore) index() string {
	return filepath.Join(c.fcfg.StoreDir, msgDir, streamStreamStateFile)
}

// requireKnown fails unless the store has seq in memory as the last sequence of the subject.
func (c *lastSeqStore) requireKnown(subj string, seq uint64) {
	c.t.Helper()
	c.fs.mu.RLock()
	defer c.fs.mu.RUnlock()
	info, ok := c.fs.psim.Find([]byte("kv." + subj))
	require_True(c.t, ok)
	require_Equal(c.t, atomic.LoadUint64(&info.last), seq)
}

// index.db has the last sequence relative to the first one of the stream. Both must come from the same moment, however
// the first one moves.
func TestFileStoreLastSeqInIndex(t *testing.T) {
	quiet := []string{"q1", "q2", "q3"}
	for _, test := range []struct {
		name string
		cfg  StreamConfig
		// move changes the first sequence of a store that has 1 to 9, with the quiet subjects at 4, 5 and 8.
		move  func(c *lastSeqStore) error
		first uint64
	}{
		{"FirstStays", StreamConfig{}, func(c *lastSeqStore) error { return nil }, 1},
		{"FirstRemoved", StreamConfig{}, func(c *lastSeqStore) error { _, err := c.fs.RemoveMsg(1); return err }, 2},
		{"PurgedUpToSequence", StreamConfig{}, func(c *lastSeqStore) error { _, err := c.fs.PurgeEx(_EMPTY_, 4, 0); return err }, 4},
		{"SubjectPurged", StreamConfig{}, func(c *lastSeqStore) error { _, err := c.fs.PurgeEx("kv.b", 0, 0); return err }, 4},
		{"LimitReached", StreamConfig{MaxMsgs: 9}, func(c *lastSeqStore) error { c.store([]string{"b", "b"}); return nil }, 3},
		{"PurgedToLaterStart", StreamConfig{}, func(c *lastSeqStore) error {
			if _, err := c.fs.purge(1_000_000); err != nil {
				return err
			}
			c.store([]string{"b", "b", "b"}, quiet[:2], []string{"b", "b", "q3", "b"})
			return nil
		}, 1_000_000},
	} {
		testFileStoreAllPermutations(t, func(t *testing.T, fcfg FileStoreConfig) {
			t.Run(test.name, func(t *testing.T) {
				c := newLastSeqStore(t, fcfg, test.cfg)
				c.store([]string{"b", "b", "b"}, quiet[:2], []string{"b", "b", "q3", "b"})
				require_NoError(t, c.fs.forceWriteFullState())
				require_NoError(t, test.move(c))
				require_Equal(t, c.fs.State().FirstSeq, test.first)
				want := make(map[string]uint64)
				for _, subj := range quiet {
					named, held := lastSeqs(t, c.fs, "kv."+subj)
					require_Equal(t, named, held)
					require_True(t, held > 0)
					want[subj] = held
				}

				// The snapshot has the index as well, without encryption.
				sr, err := c.fs.Snapshot(5*time.Second, true, false)
				require_NoError(t, err)
				snap, err := io.ReadAll(sr.Reader)
				require_NoError(t, err)

				check := func(c *lastSeqStore) {
					t.Helper()
					for subj, seq := range want {
						c.requireKnown(subj, seq)
						named, held := lastSeqs(t, c.fs, "kv."+subj)
						require_Equal(t, named, seq)
						require_Equal(t, held, seq)
					}
				}
				check(c.openLeft())
				c.restart()
				require_Equal(t, c.fs.State().FirstSeq, test.first)
				check(c)

				restored := &lastSeqStore{t: t, cfg: c.cfg, fcfg: c.fcfg, created: c.created}
				restored.fcfg.StoreDir = t.TempDir()
				files := 0
				for tr := tar.NewReader(s2.NewReader(bytes.NewReader(snap))); ; {
					hdr, err := tr.Next()
					if err == io.EOF {
						break
					}
					require_NoError(t, err)
					fn := filepath.Join(restored.fcfg.StoreDir, filepath.Clean(hdr.Name))
					require_NoError(t, os.MkdirAll(filepath.Dir(fn), defaultDirPerms))
					buf, err := io.ReadAll(tr)
					require_NoError(t, err)
					require_NoError(t, os.WriteFile(fn, buf, defaultFilePerms))
					if filepath.Base(fn) == streamStreamStateFile {
						files++
					}
				}
				require_Equal(t, files, 1)
				restored.open()
				defer restored.fs.Stop()
				check(restored)
			})
		})
	}
}

// index.db has 31 bits for a last sequence. One that is too far from the first is left out.
func TestFileStoreLastSeqInIndexFarFromFirst(t *testing.T) {
	c := newLastSeqStore(t, FileStoreConfig{Cipher: NoCipher}, StreamConfig{})
	const far = 1<<31 - 1 // The last one that fits, in a stream that begins with 1.
	c.store([]string{"first"})
	require_NoError(t, c.fs.SkipMsgs(2, far-2))
	c.store([]string{"fits", "too-far", "farther"})
	want := map[string]uint64{"first": 1, "fits": far, "too-far": far + 1, "farther": far + 2}
	saved := map[string]uint64{"first": 1, "fits": far, "too-far": 0, "farther": 0}
	c.restart()
	for subj, seq := range want {
		require_Equal(t, savedLastSeq(t, c.fs, "kv."+subj), saved[subj])
		c.requireKnown(subj, saved[subj])
		got, err := c.fs.LoadLastSeq("kv." + subj)
		require_NoError(t, err)
		require_Equal(t, got, seq)
	}

	// Once the first message is gone, they fit.
	_, err := c.fs.RemoveMsg(1)
	require_NoError(t, err)
	c.restart()
	delete(want, "first")
	for subj, seq := range want {
		require_Equal(t, savedLastSeq(t, c.fs, "kv."+subj), seq)
		c.requireKnown(subj, seq)
	}
}

// A version that doesn't know of the last sequences in index.db reads it as before.
func TestFileStoreLastSeqInIndexHiddenFromOlderVersions(t *testing.T) {
	c := newLastSeqStore(t, FileStoreConfig{Cipher: NoCipher}, StreamConfig{})
	for i := range 50 {
		c.store([]string{"busy", fmt.Sprintf("quiet%d", i), "busy"})
	}
	require_NoError(t, c.fs.forceWriteFullState())
	buf, err := os.ReadFile(c.index())
	require_NoError(t, err)
	require_Equal(t, buf[1], 4)

	// This is how 2.15 reads the subjects.
	bi := hdrLen
	readU64 := func() uint64 {
		v, n := binary.Uvarint(buf[bi:])
		require_True(t, n > 0)
		bi += n
		return v
	}
	for range 6 {
		readU64() // The state.
	}
	numSubjects := readU64()
	require_Equal(t, numSubjects, 51)
	for range numSubjects {
		lsubj := int(readU64())
		subj := buf[bi : bi+lsubj]
		bi += lsubj
		old := psi{total: readU64(), fblk: uint32(readU64())}
		old.lblk = uint32(readU64())
		info, ok := c.fs.psim.Find(subj)
		require_True(t, ok)
		require_Equal(t, savedLastSeq(t, c.fs, string(subj)), info.last)
		require_True(t, info.last > 0)
		require_Equal(t, old, psi{total: info.total, fblk: info.fblk, lblk: info.lblk})
	}
	require_Equal(t, readU64(), uint64(len(c.fs.blks)))
}

// A limit removes a message without a trace in the files. Once its block is rewritten without it, an index.db from before
// must not name it any more.
func TestFileStoreIndexOutdatedByRewrittenBlock(t *testing.T) {
	newStore := func(t *testing.T, fcfg FileStoreConfig, cfg StreamConfig) *lastSeqStore {
		c := newLastSeqStore(t, fcfg, cfg)
		c.store([]string{"b", "a"}, []string{"b", "a", "a", "a"}, []string{"b"}, []string{"b"})
		require_NoError(t, c.fs.FlushAllPending())
		require_NoError(t, c.fs.forceWriteFullState())
		require_Equal(t, savedLastSeq(t, c.fs, "kv.a"), 6)
		return c
	}
	block := func(t *testing.T, c *lastSeqStore, seq uint64) *msgBlock {
		t.Helper()
		c.fs.mu.RLock()
		defer c.fs.mu.RUnlock()
		mb := c.fs.selectMsgBlock(seq)
		require_NotNil(t, mb)
		return mb
	}
	requireHeld := func(t *testing.T, c *lastSeqStore, last uint64) {
		t.Helper()
		left := c.openLeft()
		named, held := lastSeqs(t, left.fs, "kv.a")
		require_Equal(t, held, last)
		require_Equal(t, named, last)
		// The number of messages is right as well, since a limit per subject goes by it.
		var state StreamState
		left.fs.FastState(&state)
		var msgs uint64
		for seq := state.FirstSeq; seq <= state.LastSeq; seq++ {
			if sm, err := left.fs.LoadMsg(seq, nil); err == nil && sm.subj == "kv.a" {
				msgs++
			}
		}
		require_Equal(t, left.fs.SubjectsTotals("kv.a")["kv.a"], msgs)
	}
	removeByLimit := func(t *testing.T, c *lastSeqStore, seqs ...uint64) {
		t.Helper()
		for _, seq := range seqs {
			c.fs.mu.Lock()
			removed, err := c.fs.removeMsgViaLimits(seq)
			c.fs.mu.Unlock()
			require_NoError(t, err)
			require_True(t, removed)
		}
	}

	t.Run("PeriodicSync", func(t *testing.T) {
		c := newStore(t, FileStoreConfig{Cipher: NoCipher}, StreamConfig{})
		removeByLimit(t, c, 4, 5, 6)
		// Nothing tells of the removal yet.
		left := c.openLeft()
		left.requireKnown("a", 6)
		requireHeld(t, c, 6)
		c.fs.syncBlocks()
		requireHeld(t, c, 2)
		c.restart()
		_, err := os.Stat(c.index())
		require_NoError(t, err)
		requireHeld(t, c, 2)
	})

	t.Run("MaxAge", func(t *testing.T) {
		c := newLastSeqStore(t, FileStoreConfig{Cipher: NoCipher}, StreamConfig{MaxAge: time.Hour})
		ts := time.Now().Add(500*time.Millisecond - time.Hour).UnixNano()
		require_NoError(t, c.fs.StoreRawMsg("kv.a", nil, make([]byte, 1000), 1, ts, 0, false))
		c.store([]string{"b"}, []string{"b"})
		require_NoError(t, c.fs.forceWriteFullState())
		require_Equal(t, savedLastSeq(t, c.fs, "kv.a"), 1)
		checkFor(t, 10*time.Second, 5*time.Millisecond, func() error {
			var state StreamState
			if c.fs.FastState(&state); state.Msgs != 2 {
				return fmt.Errorf("%d messages, expected 2", state.Msgs)
			}
			return nil
		})
		c.fs.syncBlocks()
		requireHeld(t, c, 0)
	})

	// The messages of a block that goes on for its tombstones are all gone.
	t.Run("OnlyTombstonesLeft", func(t *testing.T) {
		c := newLastSeqStore(t, FileStoreConfig{Cipher: NoCipher}, StreamConfig{})
		c.store([]string{"b", "a", "b"})
		_, _, err := c.fs.StoreMsg("kv.a", nil, nil, 0)
		require_NoError(t, err)
		_, err = c.fs.RemoveMsg(1)
		require_NoError(t, err)
		c.store(nil, []string{"b"})
		require_NoError(t, c.fs.forceWriteFullState())
		require_Equal(t, savedLastSeq(t, c.fs, "kv.a"), 4)
		removeByLimit(t, c, 4)
		requireHeld(t, c, 2)
	})

	// The next message of a subject can wait for its flush when the limit removes the one before.
	stopFlusher := func(t *testing.T, c *lastSeqStore) {
		c.fs.mu.Lock()
		defer c.fs.mu.Unlock()
		lmb := c.fs.lmb
		lmb.mu.Lock()
		defer lmb.mu.Unlock()
		if lmb.qch != nil {
			close(lmb.qch)
		}
		lmb.qch, lmb.fch = nil, nil
	}
	rewrite := func(t *testing.T, mb *msgBlock) {
		t.Helper()
		mb.fs.mu.Lock()
		defer mb.fs.mu.Unlock()
		mb.mu.Lock()
		defer mb.mu.Unlock()
		require_NoError(t, mb.compact())
	}
	t.Run("NextMessageNotFlushed", func(t *testing.T) {
		c := newLastSeqStore(t, FileStoreConfig{Cipher: NoCipher, AsyncFlush: true}, StreamConfig{MaxMsgsPer: 1})
		c.store([]string{"b", "a", "c"}, []string{"b"})
		require_NoError(t, c.fs.FlushAllPending())
		require_NoError(t, c.fs.forceWriteFullState())
		require_Equal(t, savedLastSeq(t, c.fs, "kv.a"), 2)
		stopFlusher(t, c)
		_, _, err := c.fs.StoreMsg("kv.a", nil, nil, 0)
		require_NoError(t, err)
		c.requireKnown("a", 5)
		rewrite(t, block(t, c, 3))
		requireHeld(t, c, 0)
	})
	t.Run("TombstoneNotFlushed", func(t *testing.T) {
		c := newStore(t, FileStoreConfig{Cipher: NoCipher, AsyncFlush: true}, StreamConfig{})
		stopFlusher(t, c)
		_, err := c.fs.RemoveMsg(6)
		require_NoError(t, err)
		rewrite(t, block(t, c, 3))
		requireHeld(t, c, 5)
	})
	t.Run("TombstoneOfErasedNotFlushed", func(t *testing.T) {
		c := newStore(t, FileStoreConfig{Cipher: NoCipher, AsyncFlush: true}, StreamConfig{})
		stopFlusher(t, c)
		_, err := c.fs.EraseMsg(6)
		require_NoError(t, err)
		requireHeld(t, c, 5)
	})

	// index.db is gone before the block's file changes, not only after.
	for _, test := range []struct {
		name string
		op   func(c *lastSeqStore) error
	}{
		{"Rewrite", func(c *lastSeqStore) error {
			c.fs.mu.Lock()
			defer c.fs.mu.Unlock()
			if _, err := c.fs.removeMsgViaLimits(6); err != nil {
				return err
			}
			mb := c.fs.selectMsgBlock(3)
			mb.mu.Lock()
			defer mb.mu.Unlock()
			return mb.compact()
		}},
		{"Erase", func(c *lastSeqStore) error { _, err := c.fs.EraseMsg(6); return err }},
		{"PurgeUpToSequence", func(c *lastSeqStore) error { _, err := c.fs.PurgeEx(_EMPTY_, 7, 0); return err }},
	} {
		t.Run("Before"+test.name, func(t *testing.T) {
			// The tombstone doesn't have to wait for the disk.
			c := newLastSeqStore(t, FileStoreConfig{Cipher: NoCipher, AsyncFlush: true}, StreamConfig{})
			_, _, err := c.fs.StoreMsg("kv.b", nil, make([]byte, compactMinimum), 0)
			require_NoError(t, err)
			c.store([]string{"b", "a", "a", "a", "a", "b"}, []string{"b"})
			_, err = c.fs.LoadMsg(1, nil)
			require_NoError(t, err)
			require_NoError(t, c.fs.FlushAllPending())
			require_NoError(t, c.fs.forceWriteFullState())
			require_Equal(t, savedLastSeq(t, c.fs, "kv.a"), 6)
			// The new file waits for the disk.
			for range c.fs.dios.cap() {
				c.fs.dios.acquire()
			}
			done := make(chan error, 1)
			go func() { done <- test.op(c) }()
			var gone bool
			for deadline := time.Now().Add(5 * time.Second); !gone && time.Now().Before(deadline); time.Sleep(time.Millisecond) {
				_, err = os.Stat(c.index())
				gone = os.IsNotExist(err)
			}
			for range c.fs.dios.cap() {
				c.fs.dios.release()
			}
			require_NoError(t, <-done)
			require_True(t, gone)
		})
	}

	// A write of index.db that began before the removal can end after it.
	t.Run("IndexWrittenMeanwhile", func(t *testing.T) {
		c := newStore(t, FileStoreConfig{Cipher: NoCipher}, StreamConfig{})
		buf, err := os.ReadFile(c.index())
		require_NoError(t, err)
		before := c.fs.gone.Load()
		removeByLimit(t, c, 6)
		rewrite(t, block(t, c, 3))
		c.fs.wfsmu.Lock()
		written, err := c.fs.writeIndex(buf, before)
		c.fs.wfsmu.Unlock()
		require_NoError(t, err)
		require_False(t, written)
		requireHeld(t, c, 5)
		// The next write, which comes with the timer, makes up for it.
		require_NoError(t, c.fs.writeFullState())
		require_Equal(t, savedLastSeq(t, c.fs, "kv.a"), 0) // Unknown since the removal.
		require_Equal(t, savedLastSeq(t, c.fs, "kv.b"), 8)
		requireHeld(t, c, 5)
	})

	t.Run("IndexWrittenAfterRemoval", func(t *testing.T) {
		c := newStore(t, FileStoreConfig{Cipher: NoCipher}, StreamConfig{})
		removeByLimit(t, c, 6)
		require_NoError(t, c.fs.forceWriteFullState())
		want, err := os.ReadFile(c.index())
		require_NoError(t, err)
		// It names nothing that the block loses now, so it stays for a start after a kill.
		rewrite(t, block(t, c, 3))
		buf, err := os.ReadFile(c.index())
		require_NoError(t, err)
		require_True(t, bytes.Equal(buf, want))
		requireHeld(t, c, 5)
	})

	// The state of the TTLs doesn't depend on index.db. After a kill, the start reads the messages from where it ends.
	t.Run("OtherFilesStillWritten", func(t *testing.T) {
		c := newLastSeqStore(t, FileStoreConfig{Cipher: NoCipher}, StreamConfig{AllowMsgTTL: true})
		c.store([]string{"b", "a"})
		c.fs.idxMu.Lock()
		c.fs.idxMin = c.fs.gone.Load() + 1
		c.fs.idxMu.Unlock()
		require_NoError(t, c.fs.forceWriteFullState())
		_, err := os.Stat(c.index())
		require_True(t, os.IsNotExist(err))
		_, err = os.Stat(filepath.Join(c.fcfg.StoreDir, msgDir, ttlStreamStateFile))
		require_NoError(t, err)
		c.fs.gone.Add(1)
		require_NoError(t, c.fs.forceWriteFullState())
		_, err = os.Stat(c.index())
		require_NoError(t, err)
	})

	// A store that stops has written index.db for the next start, so a sync that is still running must leave it.
	t.Run("StoreStopsMeanwhile", func(t *testing.T) {
		c := newStore(t, FileStoreConfig{Cipher: NoCipher}, StreamConfig{})
		removeByLimit(t, c, 4, 5, 6)
		mb := block(t, c, 3)
		c.fs.mu.Lock()
		c.fs.firstMoved = true
		c.fs.mu.Unlock()
		mb.mu.Lock()
		mb.needKeySync = true
		synced := make(chan struct{})
		go func() {
			c.fs.syncBlocks()
			close(synced)
		}()
		checkFor(t, 5*time.Second, time.Millisecond, func() error {
			c.fs.mu.Lock()
			if !c.fs.firstMoved {
				return nil
			}
			c.fs.mu.Unlock()
			return errors.New("the sync hasn't begun")
		})
		// It decides to rewrite the block, and needs the store's lock for it.
		mb.mu.Unlock()
		checkFor(t, 5*time.Second, time.Millisecond, func() error {
			mb.mu.Lock()
			defer mb.mu.Unlock()
			if mb.needKeySync {
				return errors.New("the sync hasn't come to the block")
			}
			return nil
		})
		c.fs.closeAllMsgBlocks(false)
		c.fs.mu.Unlock()
		<-synced
		_, err := os.Stat(c.index())
		require_NoError(t, err)
	})
}
