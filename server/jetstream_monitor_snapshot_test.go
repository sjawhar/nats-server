package server

import (
	"fmt"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

func TestJetStreamClusterMonitorStopInterruptsSnapshot(t *testing.T) {
	for _, shutdown := range []bool{false, true} {
		t.Run(fmt.Sprintf("shutdown=%t", shutdown), func(t *testing.T) {
			c := createJetStreamClusterExplicit(t, "R3S", 3)
			defer c.shutdown()
			nc, js := jsClientConnect(t, c.randomServer())
			defer nc.Close()
			_, err := js.AddStream(&nats.StreamConfig{Name: "TEST", Subjects: []string{"foo"}, Storage: nats.FileStorage, Replicas: 3})
			require_NoError(t, err)
			for _, body := range []string{"kept-before-snapshot", "received-before-stop", "withheld-until-restart"} {
				_, err = js.Publish("foo", []byte(body))
				require_NoError(t, err)
			}
			checkFor(t, 2*time.Second, 10*time.Millisecond, func() error {
				return checkState(t, c, globalAccountName, "TEST")
			})

			rs := c.randomNonStreamLeader(globalAccountName, "TEST")
			mset, err := rs.globalAccount().lookupStream("TEST")
			require_NoError(t, err)
			n := mset.raftNode().(*raft)
			n.SetObserver(true)
			checkFor(t, time.Second, time.Millisecond, func() error {
				_, commit, applied := n.Progress()
				if commit != applied || mset.catchup.Load() {
					return fmt.Errorf("follower has not finished applying its existing state")
				}
				return nil
			})
			_, _, applied := n.Progress()
			snap := mset.stateSnapshot()
			require_NoError(t, mset.store.Truncate(1))
			mset.mu.Lock()
			mset.lseq = 1
			mset.mu.Unlock()
			fs := mset.Store().(*fileStore)
			fs.mu.RLock()
			fcfg, cfg, created := fs.fcfg, fs.cfg.StreamConfig, fs.cfg.Created
			fcfg.srv = nil
			lmb := fs.lmb
			fs.mu.RUnlock()
			require_NotNil(t, lmb)
			lmb.mu.Lock()
			if lmb.qch != nil {
				close(lmb.qch)
				lmb.qch = nil
			}
			lmb.mu.Unlock()
			checkFor(t, 2*time.Second, 10*time.Millisecond, func() error {
				lmb.mu.RLock()
				defer lmb.mu.RUnlock()
				if lmb.flusher {
					return fmt.Errorf("message flusher still running")
				}
				return nil
			})

			syncSubject, stopSubject := "test.snapshot.sync."+n.ID(), "test.snapshot.stop."+n.ID()
			mset.mu.Lock()
			assignment := mset.sa.clone()
			assignment.Sync = syncSubject
			mset.sa = assignment
			mset.mu.Unlock()
			sys, err := nats.Connect(rs.ClientURL(), nats.UserInfo("admin", "s3cr3t!"))
			require_NoError(t, err)
			defer sys.Close()
			requests, err := sys.SubscribeSync(syncSubject)
			require_NoError(t, err)
			defer requests.Unsubscribe()
			stops, err := sys.SubscribeSync(stopSubject)
			require_NoError(t, err)
			defer stops.Unsubscribe()
			require_NoError(t, sys.Flush())
			initialSemaphore := len(rs.syncOutSem)
			require_Equal(t, initialSemaphore, cap(rs.syncOutSem))
			injectedIndex := applied + 1
			n.Lock()
			previousCommit := n.commit
			n.commit = injectedIndex
			n.Unlock()
			defer func() {
				n.Lock()
				n.commit = previousCommit
				n.Unlock()
			}()

			_, err = n.ApplyQ().push(newCommittedEntry(injectedIndex, []*Entry{newEntry(EntrySnapshot, snap)}))
			require_NoError(t, err)
			request, err := requests.NextMsg(time.Second)
			require_NoError(t, err)
			rs.mu.RLock()
			system := rs.sys.client
			rs.mu.RUnlock()
			system.mu.Lock()
			var snapshotSubscription *subscription
			for _, sub := range system.subs {
				if string(sub.subject) == request.Reply {
					snapshotSubscription = sub
					break
				}
			}
			system.mu.Unlock()
			require_NotNil(t, snapshotSubscription)
			if got := len(rs.syncOutSem); got != initialSemaphore-1 {
				t.Fatalf("held snapshot uses %d semaphore tokens, want exactly one", initialSemaphore-got)
			}
			defer func() {
				_ = sys.Publish(request.Reply, encodeStreamMsg("foo", _EMPTY_, nil, []byte("released-for-cleanup"), 3, time.Now().UnixNano(), false))
				_ = sys.Publish(request.Reply, nil)
				_ = sys.Flush()
			}()
			require_NoError(t, sys.PublishRequest(request.Reply, stopSubject, encodeStreamMsg("foo", _EMPTY_, nil, []byte("received-before-stop"), 2, time.Now().UnixNano(), false)))
			require_NoError(t, sys.Flush())
			checkFor(t, time.Second, time.Millisecond, func() error {
				var sm StoreMsg
				msg, err := fs.LoadMsg(2, &sm)
				if err != nil {
					return err
				}
				if string(msg.msg) != "received-before-stop" {
					return fmt.Errorf("wrong partial catchup message: %q", msg.msg)
				}
				return nil
			})
			require_True(t, lmb.pendingWriteSize() > 0)
			checkFor(t, time.Second, time.Millisecond, func() error {
				buf := make([]byte, 1<<20)
				buf = buf[:runtime.Stack(buf, true)]
				for _, trace := range strings.Split(string(buf), "\n\n") {
					if strings.Contains(trace, fmt.Sprintf("(*stream).processSnapshot(%p,", mset)) && strings.Contains(trace, "[select]") {
						return nil
					}
				}
				return fmt.Errorf("stream monitor is not blocked in processSnapshot")
			})
			require_True(t, mset.catchup.Load())
			n.RLock()
			paused := n.paused
			n.RUnlock()
			require_True(t, paused)
			select {
			case <-rs.quitCh:
				t.Fatal("server quit before monitor cancellation")
			case <-n.QuitC():
				t.Fatal("raft quit before monitor cancellation")
			default:
			}

			stopped := make(chan struct{})
			go func() {
				if shutdown {
					rs.Shutdown()
				} else {
					mset.stopMonitoring()
				}
				close(stopped)
			}()
			select {
			case <-stopped:
			case <-time.After(time.Second):
				t.Error("monitor cancellation did not end the interrupted snapshot within one second")
				require_NoError(t, sys.Publish(request.Reply, encodeStreamMsg("foo", _EMPTY_, nil, []byte("released-for-cleanup"), 3, time.Now().UnixNano(), false)))
				require_NoError(t, sys.Publish(request.Reply, nil))
				require_NoError(t, sys.Flush())
				select {
				case <-stopped:
				case <-time.After(time.Second):
					t.Fatal("monitor did not end after releasing the interrupted transfer")
				}
				return
			}
			require_False(t, mset.catchup.Load())
			require_False(t, mset.isMonitorRunning())
			if shutdown {
				system.mu.Lock()
				closed := system.isClosed()
				system.mu.Unlock()
				require_True(t, closed)
				rs.mu.RLock()
				eventingStopped := rs.sys == nil
				rs.mu.RUnlock()
				require_True(t, eventingStopped)
			} else {
				require_True(t, snapshotSubscription.isClosed())
				if got := len(rs.syncOutSem); got != initialSemaphore {
					t.Fatalf("snapshot cancellation returned %d semaphore tokens, want original capacity %d", got, initialSemaphore)
				}
			}
			require_True(t, len(rs.syncOutSem) > 0)
			_, commitAfter, after := n.Progress()
			if commitAfter < injectedIndex {
				t.Fatalf("snapshot index %d is above commit %d, so applied-index protection was not tested", injectedIndex, commitAfter)
			}
			if after != applied {
				t.Fatalf("snapshot cancellation advanced applied from %d to %d at eligible index %d", applied, after, injectedIndex)
			}
			n.RLock()
			stillPaused := n.paused
			n.RUnlock()
			require_True(t, stillPaused)
			_, registered := rs.ipQueues.Load(fmt.Sprintf("[ACC:%s] stream '%s' snapshot", globalAccountName, "TEST"))
			require_False(t, registered)
			if !shutdown {
				for {
					msg, err := stops.NextMsg(time.Second)
					require_NoError(t, err)
					if string(msg.Data) == errCatchupStreamStopped.Error() {
						break
					}
				}
				require_True(t, rs.running.Load())
				rs.Shutdown()
			}
			require_Equal(t, lmb.pendingWriteSize(), 0)
			reopened, err := newFileStoreWithCreated(fcfg, cfg, created, nil, nil)
			require_NoError(t, err)
			for seq, body := range map[uint64]string{1: "kept-before-snapshot", 2: "received-before-stop"} {
				var sm StoreMsg
				msg, err := reopened.LoadMsg(seq, &sm)
				require_NoError(t, err)
				require_Equal(t, string(msg.msg), body)
			}
			require_NoError(t, reopened.Stop())
			restarted := c.restartServer(rs)
			c.waitOnServerCurrent(restarted)
			nc2, js2 := jsClientConnect(t, c.streamLeader(globalAccountName, "TEST"))
			defer nc2.Close()
			checkFor(t, 2*time.Second, 10*time.Millisecond, func() error {
				return checkState(t, c, globalAccountName, "TEST")
			})
			_, err = js2.Publish("foo", []byte("normal-replication-after-restart"))
			require_NoError(t, err)
			checkFor(t, 2*time.Second, 10*time.Millisecond, func() error {
				return checkState(t, c, globalAccountName, "TEST")
			})
		})
	}
}

func TestJetStreamMonitorQuitBelongsToItsGeneration(t *testing.T) {
	mset := &stream{}
	mset.startMonitorWg()
	old := mset.monitorQuitC()
	mset.monitorWg.Done()
	mset.stopMonitoring()
	select {
	case <-old:
	default:
		t.Fatal("stopped monitor generation still has an open quit channel")
	}
	mset.startMonitorWg()
	current := mset.monitorQuitC()
	require_True(t, old != current)
	select {
	case <-current:
		t.Fatal("stopping the old monitor canceled the new generation")
	default:
	}
	mset.monitorWg.Done()
	mset.stopMonitoring()
	select {
	case <-current:
	default:
		t.Fatal("new monitor generation did not receive its own stop")
	}
}
