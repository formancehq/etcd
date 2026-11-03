// Copyright 2026 The etcd Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package integration_test

import (
	"context"
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/client/pkg/v3/types"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	"go.etcd.io/etcd/tests/v3/framework/integration"
	"go.uber.org/zap"
)

// TestRealServersReplayAfterAppliedOverwriteSnapshot exercises the exact
// history from etcd#22442 with real servers: an uncommitted tail is overwritten
// by a new leader, the overwrite is committed and applied on the old leader,
// that leader snapshots at the overwrite index, and then restarts before a
// later append can rewrite the WAL segment.
func TestRealServersReplayAfterAppliedOverwriteSnapshot(t *testing.T) {
	integration.BeforeTest(t)
	cluster, gates := newNetworkCluster(t)
	defer cluster.Terminate(t)

	actors := createUncommittedTailAndElectReplacementLeader(t, cluster, gates)
	snapshotIndex := applyReplacementAndCreateSnapshot(t, cluster, actors)
	replayedSnapshot, replayed := restartNodeAndReadWALReplay(t, cluster, actors)
	require.Equal(t, snapshotIndex, replayedSnapshot)
	t.Logf("phase=wal-replay snapshot-index=%d replayed-entries=%v", replayedSnapshot, replayed)
	verifyClientWriteAfterRestart(t, cluster, actors)
}

type overwriteSnapshotActors struct {
	oldLeader *integration.Member
	newLeader *integration.Member
	third     *integration.Member
}

func createUncommittedTailAndElectReplacementLeader(t *testing.T, cluster *integration.Cluster, gates []*peerGate) overwriteSnapshotActors {
	t.Helper()
	oldLeaderIndex := cluster.WaitLeader(t)
	oldLeader := cluster.Members[oldLeaderIndex]
	for _, gate := range gates {
		gate.block()
	}

	// These normal client writes enter the old leader's WAL but cannot commit
	// while every peer connection is blocked.
	const proposalCount = 5
	var proposalWG sync.WaitGroup
	proposalErrs := make(chan error, proposalCount)
	for i := 0; i < proposalCount; i++ {
		i := i
		proposalWG.Go(func() {
			ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
			_, err := oldLeader.ServerClient.Put(ctx, fmt.Sprintf("tail-%d", i), "stale")
			cancel()
			proposalErrs <- err
		})
	}
	proposalWG.Wait()
	close(proposalErrs)
	for err := range proposalErrs {
		require.Error(t, err)
	}

	oldLeader.Stop(t)
	followers := make([]*integration.Member, 0, 2)
	for i, member := range cluster.Members {
		if i != oldLeaderIndex {
			gates[i].unblock()
			followers = append(followers, member)
		}
	}
	newLeader := followers[cluster.WaitMembersForLeader(t, followers)]
	third := followers[1-indexOfMember(followers, newLeader)]
	t.Logf("phase=roles old-leader=%s replacement-leader=%s stale-follower=%s", oldLeader.Name, newLeader.Name, third.Name)

	return overwriteSnapshotActors{oldLeader: oldLeader, newLeader: newLeader, third: third}
}

func applyReplacementAndCreateSnapshot(t *testing.T, cluster *integration.Cluster, actors overwriteSnapshotActors) uint64 {
	t.Helper()
	// Keep the third voter on the old log. The new leader and the restarted
	// former leader still form a quorum for the replacement write.
	t.Logf("phase=replacement isolate=%s quorum=%s,%s", actors.third.Name, actors.newLeader.Name, actors.oldLeader.Name)
	actors.third.Pause()
	require.NoError(t, actors.oldLeader.Restart(t))
	newLeaderIndex := indexOfMember(cluster.Members, actors.newLeader)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	_, err := cluster.Client(newLeaderIndex).Put(ctx, "replacement", "committed")
	cancel()
	require.NoError(t, err)

	// SnapshotCount=1 makes the applied replacement trigger a normal snapshot.
	require.Eventually(t, func() bool {
		return actors.oldLeader.Server.AppliedIndex() >= actors.newLeader.Server.AppliedIndex()
	}, 15*time.Second, 100*time.Millisecond)
	ctx, cancel = context.WithTimeout(t.Context(), 5*time.Second)
	replacement, err := actors.oldLeader.ServerClient.Get(ctx, "replacement")
	cancel()
	require.NoError(t, err)
	require.Len(t, replacement.Kvs, 1)
	targetAppliedIndex := actors.oldLeader.Server.AppliedIndex()
	var snapshotIndex uint64
	require.Eventually(t, func() bool {
		snapshots, snapshotErr := wal.ValidSnapshotEntries(zap.NewNop(), actors.oldLeader.WALDir())
		if snapshotErr != nil || len(snapshots) == 0 {
			return false
		}
		snapshotIndex = snapshots[len(snapshots)-1].GetIndex()
		return snapshotIndex >= targetAppliedIndex
	}, 15*time.Second, 100*time.Millisecond)
	require.Equal(t, targetAppliedIndex, snapshotIndex,
		"the snapshot must cover the applied replacement before restart")
	t.Logf("phase=snapshot replacement-applied-index=%d snapshot-index=%d node=%s", targetAppliedIndex, snapshotIndex, actors.oldLeader.Name)
	return snapshotIndex
}

func restartNodeAndReadWALReplay(t *testing.T, cluster *integration.Cluster, actors overwriteSnapshotActors) (uint64, []walShape) {
	t.Helper()
	actors.oldLeader.Stop(t)
	actors.newLeader.Stop(t)
	actors.third.Resume()
	t.Logf("phase=restart stopped=%s,%s resumed=%s restarting=%s", actors.oldLeader.Name, actors.newLeader.Name, actors.third.Name, actors.oldLeader.Name)
	require.NoError(t, actors.oldLeader.Restart(t))
	return readWALReplay(t, actors.oldLeader.WALDir())
}

func verifyClientWriteAfterRestart(t *testing.T, cluster *integration.Cluster, actors overwriteSnapshotActors) {
	t.Helper()
	postRestart := []*integration.Member{actors.oldLeader, actors.third}
	elected := postRestart[cluster.WaitMembersForLeader(t, postRestart)]
	t.Logf("phase=reelection survivors=%s,%s elected=%s", actors.oldLeader.Name, actors.third.Name, elected.Name)
	electedIndex := indexOfMember(cluster.Members, elected)
	// This is the client-visible oracle: a healthy two-member cluster must
	// accept a new write after the election. The stale replay causes the leader
	// to fail to commit the write and the client request times out.
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	_, err := cluster.Client(electedIndex).Put(ctx, "after-restart", "ok")
	cancel()
	require.NoError(t, err)
	ctx, cancel = context.WithTimeout(t.Context(), 10*time.Second)
	visible, err := cluster.Client(electedIndex).Get(ctx, "replacement")
	cancel()
	require.NoError(t, err)
	require.Len(t, visible.Kvs, 1,
		"the committed replacement must remain visible after the stale election")
}

type walShape struct {
	Index uint64
	Term  uint64
}

func readWALReplay(t *testing.T, dir string) (uint64, []walShape) {
	t.Helper()
	snapshots, err := wal.ValidSnapshotEntries(zap.NewNop(), dir)
	require.NoError(t, err)
	start := &walpb.Snapshot{}
	if len(snapshots) > 0 {
		start = snapshots[len(snapshots)-1]
	}
	w, err := wal.OpenForRead(zap.NewNop(), dir, start)
	require.NoError(t, err)
	defer w.Close()
	_, _, entries, err := w.ReadAll()
	require.NoError(t, err)
	shape := make([]walShape, 0, len(entries))
	for _, entry := range entries {
		shape = append(shape, walShape{Index: entry.GetIndex(), Term: entry.GetTerm()})
	}
	return start.GetIndex(), shape
}

func newNetworkCluster(t *testing.T) (*integration.Cluster, []*peerGate) {
	cfg := &integration.ClusterConfig{Size: 3, SnapshotCount: 1, UseBridge: true}
	cluster := &integration.Cluster{Cfg: cfg}
	gates := make([]*peerGate, cfg.Size)
	for i := 0; i < cfg.Size; i++ {
		member := integration.MustNewMember(t, integration.MemberConfig{
			Name:          fmt.Sprintf("m%d", i),
			MemberNumber:  i,
			SnapshotCount: 1,
			UseBridge:     true,
		})
		gate := newPeerGate()
		member.PeerListeners[0] = &gatedListener{Listener: member.PeerListeners[0], gate: gate}
		cluster.Members = append(cluster.Members, member)
		gates[i] = gate
	}
	peerURLs := make([]string, 0, len(cluster.Members))
	for _, member := range cluster.Members {
		peerURLs = append(peerURLs, fmt.Sprintf("%s=%s", member.Name, member.PeerURLs[0].String()))
	}
	initialCluster, err := types.NewURLsMap(strings.Join(peerURLs, ","))
	require.NoError(t, err)
	for _, member := range cluster.Members {
		member.InitialPeerURLsMap = initialCluster
	}
	errCh := make(chan error, len(cluster.Members))
	for _, member := range cluster.Members {
		go func(member *integration.Member) { errCh <- member.Launch() }(member)
	}
	for range cluster.Members {
		require.NoError(t, <-errCh)
	}
	return cluster, gates
}

func indexOfMember(members []*integration.Member, wanted *integration.Member) int {
	for i, member := range members {
		if member == wanted {
			return i
		}
	}
	return -1
}

type peerGate struct {
	mu      sync.Mutex
	blocked bool
	changed chan struct{}
	conns   map[*gatedConn]struct{}
}

func newPeerGate() *peerGate {
	return &peerGate{changed: make(chan struct{}), conns: make(map[*gatedConn]struct{})}
}

func (g *peerGate) block() {
	g.mu.Lock()
	g.blocked = true
	conns := make([]*gatedConn, 0, len(g.conns))
	for conn := range g.conns {
		conns = append(conns, conn)
	}
	g.mu.Unlock()
	for _, conn := range conns {
		_ = conn.Close()
	}
}

func (g *peerGate) unblock() {
	g.mu.Lock()
	if g.blocked {
		g.blocked = false
		close(g.changed)
		g.changed = make(chan struct{})
	}
	g.mu.Unlock()
}

func (g *peerGate) wait() <-chan struct{} {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.blocked {
		return nil
	}
	return g.changed
}

func (g *peerGate) add(conn *gatedConn) {
	g.mu.Lock()
	g.conns[conn] = struct{}{}
	g.mu.Unlock()
}

func (g *peerGate) remove(conn *gatedConn) {
	g.mu.Lock()
	delete(g.conns, conn)
	g.mu.Unlock()
}

type gatedListener struct {
	net.Listener
	gate *peerGate
}

func (l *gatedListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	gated := &gatedConn{Conn: conn, gate: l.gate, closed: make(chan struct{})}
	l.gate.add(gated)
	return gated, nil
}

type gatedConn struct {
	net.Conn
	gate   *peerGate
	closed chan struct{}
	once   sync.Once
}

func (c *gatedConn) wait() error {
	if changed := c.gate.wait(); changed != nil {
		select {
		case <-changed:
		case <-c.closed:
			return net.ErrClosed
		}
	}
	return nil
}

func (c *gatedConn) Read(p []byte) (int, error) {
	if err := c.wait(); err != nil {
		return 0, err
	}
	return c.Conn.Read(p)
}

func (c *gatedConn) Write(p []byte) (int, error) {
	if err := c.wait(); err != nil {
		return 0, err
	}
	return c.Conn.Write(p)
}

func (c *gatedConn) Close() error {
	c.once.Do(func() {
		close(c.closed)
		c.gate.remove(c)
	})
	return c.Conn.Close()
}
