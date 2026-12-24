package cluster

import (
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestRedirectToLeader(t *testing.T) {
	tc := newTCluster(t, 3, nil)
	ldr := tc.waitLeader()
	var follower *tnode
	for _, tn := range tc.nodes {
		if tn != ldr {
			follower = tn
			break
		}
	}
	noFollow := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	// Followers may take a heartbeat to learn who the leader is.
	deadline := time.Now().Add(5 * time.Second)
	for {
		resp, err := noFollow.Get("http://" + follower.httpAddr + "/v1/keys/x")
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode == http.StatusTemporaryRedirect {
			if got, want := resp.Header.Get("Location"), "http://"+ldr.httpAddr+"/v1/keys/x"; got != want {
				t.Fatalf("Location = %q, want %q", got, want)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("follower never redirected; last status %d", resp.StatusCode)
		}
		time.Sleep(20 * time.Millisecond)
	}
	// A redirect-following client can write via the follower and read back.
	c := newClient(tc)
	if !c.put("k", "v", 5*time.Second) {
		t.Fatal("write via follower failed")
	}
	if got, code := c.get("k"); code != 200 || got != "v" {
		t.Fatalf("get = %q, %d", got, code)
	}
}

func TestKillLeaderNoAckedWriteLost(t *testing.T) {
	tc := newTCluster(t, 3, nil)
	tc.waitLeader()
	c := newClient(tc)
	stop := make(chan struct{})
	wg := c.writers(4, stop)

	time.Sleep(700 * time.Millisecond)
	old := tc.waitLeader()
	tc.kill(old) // leader dies mid-load
	time.Sleep(1500 * time.Millisecond)
	newLdr := tc.waitLeader()
	if newLdr == old {
		t.Fatal("dead node still leader")
	}
	close(stop)
	wg.Wait()

	if c.ackCount() == 0 {
		t.Fatal("no writes were acknowledged")
	}
	c.requireAckedPresent()

	tc.restart(old)
	state := tc.waitConverged()
	c.requireAckedInState(state)
	t.Logf("acknowledged writes: %d, keys on every node: %d", c.ackCount(), len(state))
}

func TestPartitionFollowerThenHeal(t *testing.T) {
	tc := newTCluster(t, 3, nil)
	ldr := tc.waitLeader()
	var follower *tnode
	for _, tn := range tc.nodes {
		if tn != ldr {
			follower = tn
			break
		}
	}
	c := newClient(tc)
	stop := make(chan struct{})
	wg := c.writers(4, stop)

	time.Sleep(500 * time.Millisecond)
	tc.partition(follower)
	time.Sleep(1500 * time.Millisecond) // majority keeps committing
	before := c.ackCount()
	time.Sleep(500 * time.Millisecond)
	if c.ackCount() <= before {
		t.Fatal("cluster stopped accepting writes with only one follower cut off")
	}
	close(stop)
	wg.Wait()

	c.requireAckedPresent()
	tc.heal(follower)
	state := tc.waitConverged()
	if len(dump(follower)) != len(state) {
		t.Fatalf("partitioned follower did not catch up")
	}
	c.requireAckedInState(state)
}

// An isolated leader must neither acknowledge writes nor serve linearizable
// reads, and after healing it must adopt the new leader's history.
func TestIsolatedLeaderCannotAckOrServeStrongReads(t *testing.T) {
	tc := newTCluster(t, 3, nil)
	old := tc.waitLeader()
	c := newClient(tc)
	if !c.put("before", "1", 5*time.Second) {
		t.Fatal("initial write failed")
	}

	tc.partition(old)
	// Majority elects a new leader and keeps serving.
	tc.waitLeader()
	for i := 0; i < 20; i++ {
		if !c.put(fmt.Sprintf("during-%d", i), "x", 5*time.Second) {
			t.Fatal("majority side stopped accepting writes")
		}
	}

	// Talk to the old leader directly (no HTTP redirect) while cut off.
	if err := old.node.Put(ctx(), "zombie", []byte("bad"), 0); err == nil {
		t.Fatal("isolated old leader acknowledged a write")
	}
	if _, _, err := old.node.Get(ctx(), "before", false); err == nil {
		t.Fatal("isolated old leader served a linearizable read")
	}

	tc.heal(old)
	state := tc.waitConverged()
	if _, ok := state["zombie"]; ok {
		t.Fatal("unacknowledged write from isolated leader surfaced after healing")
	}
	c.requireAckedInState(state)
}

func TestRestartAllNodesRecoversData(t *testing.T) {
	tc := newTCluster(t, 3, nil)
	tc.waitLeader()
	c := newClient(tc)
	for i := 0; i < 50; i++ {
		if !c.put(fmt.Sprintf("k%d", i), "v", 5*time.Second) {
			t.Fatal("write failed")
		}
	}
	tc.waitConverged()
	for _, tn := range tc.nodes {
		tc.kill(tn)
	}
	for _, tn := range tc.nodes {
		tc.restart(tn)
	}
	c.requireAckedPresent()
	c.requireAckedInState(tc.waitConverged())
}

func TestRollingRestartUnderLoad(t *testing.T) {
	tc := newTCluster(t, 3, nil)
	tc.waitLeader()
	c := newClient(tc)
	stop := make(chan struct{})
	wg := c.writers(4, stop)
	for _, tn := range tc.nodes {
		time.Sleep(400 * time.Millisecond)
		tc.kill(tn)
		time.Sleep(600 * time.Millisecond)
		tc.restart(tn)
		tc.waitLeader()
	}
	time.Sleep(400 * time.Millisecond)
	close(stop)
	wg.Wait()
	if c.ackCount() == 0 {
		t.Fatal("no writes acknowledged")
	}
	c.requireAckedPresent()
	c.requireAckedInState(tc.waitConverged())
}

// A follower that missed more log than the leader keeps must be brought up to
// date with a snapshot.
func TestLaggingFollowerCatchesUpViaSnapshot(t *testing.T) {
	logs := &syncBuf{}
	tc := newTCluster(t, 3, func(c *Config) {
		c.LogOutput = logs
		c.SnapshotThreshold = 20
		c.SnapshotInterval = 50 * time.Millisecond
		c.TrailingLogs = 10
	})
	ldr := tc.waitLeader()
	var follower *tnode
	for _, tn := range tc.nodes {
		if tn != ldr {
			follower = tn
			break
		}
	}
	c := newClient(tc)
	tc.partition(follower)
	for i := 0; i < 200; i++ {
		if !c.put(fmt.Sprintf("s%d", i), "v", 5*time.Second) {
			t.Fatal("write failed")
		}
	}
	time.Sleep(300 * time.Millisecond) // let the leader snapshot and truncate
	tc.heal(follower)
	state := tc.waitConverged()
	if len(dump(follower)) != 200 || len(state) != 200 {
		t.Fatalf("follower has %d keys, want 200", len(dump(follower)))
	}
	if !strings.Contains(logs.String(), "installing snapshot") {
		t.Fatal("follower caught up without a snapshot install; the test no longer exercises that path")
	}
}

// The expiry deadline is chosen once by the leader, so every replica agrees on
// when a key dies and the key really disappears everywhere.
func TestTTLExpiresOnAllReplicas(t *testing.T) {
	tc := newTCluster(t, 3, nil)
	tc.waitLeader()
	ldr := tc.waitLeader()
	if err := ldr.node.Put(ctx(), "short", []byte("v"), 400*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if err := ldr.node.Put(ctx(), "long", []byte("v"), time.Hour); err != nil {
		t.Fatal(err)
	}
	tc.waitConverged()
	for _, tn := range tc.nodes {
		if _, ok := tn.node.Store().Get("short"); !ok {
			t.Fatalf("%s: key expired too early", tn.id)
		}
	}
	time.Sleep(600 * time.Millisecond)
	for _, tn := range tc.nodes {
		if _, ok := tn.node.Store().Get("short"); ok {
			t.Fatalf("%s: key should have expired", tn.id)
		}
		if _, ok := tn.node.Store().Get("long"); !ok {
			t.Fatalf("%s: long-ttl key missing", tn.id)
		}
	}
}
