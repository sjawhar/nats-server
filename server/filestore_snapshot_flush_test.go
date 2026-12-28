//go:build !windows

package server

import (
	"bytes"
	crand "crypto/rand"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"golang.org/x/sys/unix"
)

// How long the tests below wait for what takes a few writes to a disk, or never comes.
const snapshotFlushWait = time.Minute

var halfEmptyMsg = bytes.Repeat([]byte("Z"), 1024)

// halfEmptyBlocks stores eight messages in each of n blocks and one more behind them, and removes six
// from the middle of each of the n. The blocks are too small to be compacted by the removals.
func halfEmptyBlocks(t *testing.T, fs *fileStore, n int, store func([]byte) error, remove func(uint64) error) []*msgBlock {
	t.Helper()
	for range 8*n + 1 {
		require_NoError(t, store(halfEmptyMsg))
	}
	for i := range 8 * n {
		if i%8 != 0 && i%8 != 7 {
			require_NoError(t, remove(uint64(i+1)))
		}
	}
	fs.mu.RLock()
	blks := append([]*msgBlock(nil), fs.blks[:n]...)
	fs.mu.RUnlock()
	for _, mb := range blks {
		require_True(t, isHalfEmpty(mb))
	}
	return blks
}

func newHalfEmptyStore(t *testing.T, n int) (*fileStore, []*msgBlock) {
	t.Helper()
	fs, err := newFileStore(
		FileStoreConfig{
			StoreDir:     t.TempDir(),
			BlockSize:    8 * fileStoreMsgSize("foo", nil, halfEmptyMsg),
			SyncAlways:   true,
			SyncOnFlush:  true,
			SyncInterval: time.Hour,
		},
		StreamConfig{Name: "TEST", Subjects: []string{"foo"}, Storage: FileStorage, Replicas: 3})
	require_NoError(t, err)
	return fs, halfEmptyBlocks(t, fs, n,
		func(msg []byte) error { _, _, err := fs.StoreMsg("foo", nil, msg, 0); return err },
		func(seq uint64) error { _, err := fs.RemoveMsg(seq); return err })
}

func isHalfEmpty(mb *msgBlock) bool {
	mb.mu.RLock()
	defer mb.mu.RUnlock()
	return mb.shouldCompactSync()
}

// holdRewrites keeps whoever rewrites one of blks waiting until release is called, like a disk that
// does not answer. A rewrite starts by opening a new file beside the block. It finds a pipe there,
// and opening a pipe waits for its reader. Syncing the block touches no new file and does not wait.
func holdRewrites(t *testing.T, fs *fileStore, blks ...*msgBlock) (release func()) {
	t.Helper()
	pipe := filepath.Join(fs.fcfg.StoreDir, "held")
	require_NoError(t, unix.Mkfifo(pipe, 0600))
	names := make([]string, 0, len(blks))
	for _, mb := range blks {
		name := filepath.Join(fs.fcfg.StoreDir, msgDir, fmt.Sprintf(newScan, mb.index))
		require_NoError(t, os.Link(pipe, name))
		names = append(names, name)
	}
	return sync.OnceFunc(func() {
		// Without its name, the pipe can't take the place of the block.
		for _, name := range names {
			os.Remove(name)
		}
		if reader, err := os.OpenFile(pipe, os.O_RDONLY|unix.O_NONBLOCK, 0); err == nil {
			t.Cleanup(func() { reader.Close() })
		}
	})
}

// hideFromFlush keeps a flush from waiting for a block that the timer's pass holds or waits for. The pass
// keeps the list of blocks that it began with.
func hideFromFlush(fs *fileStore, hidden *msgBlock) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	fs.blks = slices.DeleteFunc(slices.Clone(fs.blks), func(mb *msgBlock) bool { return mb == hidden })
}

// The loop that applies a replicated stream's writes flushes the store before each snapshot, and
// answers no publish until it is through.
func TestJetStreamClusterSnapshotRewritesNoBlocks(t *testing.T) {
	c := createJetStreamClusterWithTemplate(t, jsClusterSyncAlwaysTempl, "R3S", 3)
	defer c.shutdown()
	nc, js := jsClientConnect(t, c.randomServer())
	defer nc.Close()
	_, err := js.AddStream(&nats.StreamConfig{Name: "TEST", Subjects: []string{"foo"}, Storage: nats.FileStorage, Replicas: 3})
	require_NoError(t, err)

	mset, err := c.streamLeader(globalAccountName, "TEST").globalAccount().lookupStream("TEST")
	require_NoError(t, err)
	fs := mset.Store().(*fileStore)
	fs.mu.Lock()
	fs.fcfg.BlockSize = 8 * fileStoreMsgSize("foo", nil, halfEmptyMsg)
	// The timer may rewrite. Here only a snapshot is to come upon the half-empty blocks.
	fs.cancelSyncTimer()
	fs.mu.Unlock()

	publish := func(msg []byte) error {
		_, err := js.Publish("foo", msg, nats.AckWait(snapshotFlushWait))
		return err
	}
	blks := halfEmptyBlocks(t, fs, 2, publish, func(seq uint64) error { return js.DeleteMsg("TEST", seq) })
	release := holdRewrites(t, fs, blks...)
	defer release()

	// Fill the log until a snapshot has cut it.
	rn := mset.raftNode().(*raft)
	snapshotAt := func() uint64 {
		rn.RLock()
		defer rn.RUnlock()
		return rn.papplied
	}
	last := snapshotAt()
	// The log compresses what it can.
	large := make([]byte, 512*1024)
	crand.Read(large)
	for i := 0; snapshotAt() == last; i++ {
		if i == 100 {
			t.Fatal("no snapshot after 50 MB")
		}
		if err := publish(large); err != nil {
			t.Fatalf("publish %d after the last snapshot was not answered: %v", i, err)
		}
	}
	require_NoError(t, publish(large))
	for _, mb := range blks {
		require_True(t, isHalfEmpty(mb))
	}
}

// Whoever flushes more often than the timer fires must not keep it from firing.
func TestFileStoreTimerRewritesBetweenFrequentFlushes(t *testing.T) {
	fs, blks := newHalfEmptyStore(t, 10)
	defer fs.Stop()

	files := func() (size int64) {
		for _, mb := range blks {
			fi, err := os.Stat(filepath.Join(fs.fcfg.StoreDir, msgDir, fmt.Sprintf(blkScan, mb.index)))
			require_NoError(t, err)
			size += fi.Size()
		}
		return size
	}
	before := files()

	const interval = 2 * time.Second
	fs.mu.Lock()
	fs.cancelSyncTimer()
	fs.fcfg.SyncInterval = interval
	fs.setSyncTimer()
	fs.mu.Unlock()
	checkFor(t, snapshotFlushWait, interval/100, func() error {
		require_NoError(t, fs.FlushAllPending())
		if now := files(); now > before/2 {
			return fmt.Errorf("the half-empty blocks still take %d of %d bytes", now, before)
		}
		return nil
	})
}

// A rewrite takes as long as the disk needs, and the timer makes one after the other.
func TestFileStoreFlushDoesNotWaitForTimer(t *testing.T) {
	fs, blks := newHalfEmptyStore(t, 3)
	defer fs.Stop()
	held := blks[1]
	release := holdRewrites(t, fs, held)
	defer release()

	passed := make(chan struct{})
	go func() { defer close(passed); fs.syncBlocks() }()
	checkFor(t, snapshotFlushWait, time.Millisecond, func() error {
		if isHalfEmpty(blks[0]) {
			return errors.New("the first block is not rewritten yet")
		}
		return nil
	})

	// A flush does wait for the one block that is being rewritten.
	done := make(chan error, 1)
	go func() {
		hideFromFlush(fs, held)
		if _, _, err := fs.StoreMsg("foo", nil, halfEmptyMsg, 0); err != nil {
			done <- err
			return
		}
		done <- fs.FlushAllPending()
	}()
	select {
	case err := <-done:
		require_NoError(t, err)
	case <-time.After(snapshotFlushWait):
		t.Fatal("a write and a flush wait for the timer's pass")
	}
	select {
	case <-passed:
		t.Fatal("the timer's pass did not wait for the held block")
	default:
	}
	require_True(t, isHalfEmpty(blks[2]))

	release()
	require_ChanRead(t, passed, snapshotFlushWait)
	require_False(t, isHalfEmpty(blks[2]))
}

// What is written to a file outlives the process without a sync, so a test sees a missing one only
// where the sync would have failed: a flush may not succeed while a block that changed can't be synced.
func TestFileStoreFlushSyncsBlockHeldByTimer(t *testing.T) {
	fs, blks := newHalfEmptyStore(t, 2)
	defer fs.Stop()
	first, second := blks[0], blks[1]
	first.mu.Lock()
	require_True(t, first.needSync)
	// The timer clears this one when it comes to the block, which tells how far it is.
	first.noCompact = true
	first.mu.Unlock()
	fs.mu.Lock()
	fs.firstMoved = true
	fs.mu.Unlock()

	// Stop the timer's pass once it has decided to rewrite the first block and has not begun.
	// It reads the deletes of all blocks in between.
	second.mu.Lock()
	passed := make(chan struct{})
	go func() { defer close(passed); fs.syncBlocks() }()
	checkFor(t, snapshotFlushWait, time.Millisecond, func() error {
		if !isHalfEmpty(first) {
			return errors.New("the timer has not come to the first block yet")
		}
		return nil
	})
	hideFromFlush(fs, second)

	name := first.mfn
	require_NoError(t, os.Rename(name, name+".kept"))
	require_NoError(t, os.Symlink(os.DevNull, name))
	flushed := make(chan error, 1)
	go func() { flushed <- fs.FlushAllPending() }()
	var err error
	select {
	case err = <-flushed:
	case <-time.After(snapshotFlushWait):
		err = errors.New("the flush waits for the timer's pass")
	}
	require_NoError(t, os.Rename(name+".kept", name))
	second.mu.Unlock()
	require_ChanRead(t, passed, snapshotFlushWait)
	require_Error(t, err, unix.EINVAL)
}

// A removed block is back after a loss of power, with the last message that it held, if the directory was
// not synced. A directory that can't be read can't be synced, and its files still can.
func TestFileStoreFlushSyncsDirectory(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root reads every directory")
	}
	fs, blks := newHalfEmptyStore(t, 2)
	defer fs.Stop()
	for _, seq := range []uint64{1, 8} {
		_, err := fs.RemoveMsg(seq)
		require_NoError(t, err)
	}
	require_True(t, blks[0].closed)

	dir := filepath.Join(fs.fcfg.StoreDir, msgDir)
	require_NoError(t, os.Chmod(dir, 0300))
	err := fs.FlushAllPending()
	require_NoError(t, os.Chmod(dir, 0700))
	require_Error(t, err, unix.EACCES)
}
