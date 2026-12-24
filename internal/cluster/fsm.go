package cluster

import (
	"encoding/json"
	"io"
	"time"

	"github.com/hashicorp/raft"

	"github.com/ROHAN-BHUTANI/ttl-kv-service/internal/store"
)

// command is one replicated log entry. The expiry is an absolute deadline
// chosen by the leader, so applying the same entry on any replica (or on
// replay after a restart) produces the same state.
type command struct {
	Op        string    `json:"op"` // "set" or "del"
	Key       string    `json:"k"`
	Value     []byte    `json:"v,omitempty"`
	ExpiresAt time.Time `json:"e,omitempty"`
}

// fsm is the replicated state machine: it applies committed commands to the
// local store.
type fsm struct{ st *store.Store }

// Apply runs on every node, in log order. For "del" it returns whether the
// key existed, which the leader hands back to the HTTP caller.
func (f *fsm) Apply(l *raft.Log) any {
	var c command
	if err := json.Unmarshal(l.Data, &c); err != nil {
		panic("cluster: undecodable committed log entry: " + err.Error())
	}
	switch c.Op {
	case "set":
		f.st.SetUntil(c.Key, c.Value, c.ExpiresAt)
		return true
	case "del":
		return f.st.Delete(c.Key)
	}
	panic("cluster: unknown op " + c.Op)
}

func (f *fsm) Snapshot() (raft.FSMSnapshot, error) {
	return &snapshot{items: f.st.Items()}, nil
}

func (f *fsm) Restore(rc io.ReadCloser) error {
	defer rc.Close()
	var items []store.Item
	if err := json.NewDecoder(rc).Decode(&items); err != nil {
		return err
	}
	f.st.Replace(items)
	return nil
}

type snapshot struct{ items []store.Item }

func (s *snapshot) Persist(sink raft.SnapshotSink) error {
	if err := json.NewEncoder(sink).Encode(s.items); err != nil {
		_ = sink.Cancel()
		return err
	}
	return sink.Close()
}

func (s *snapshot) Release() {}
