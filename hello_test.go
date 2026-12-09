package pubsub

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	pb "github.com/libp2p/go-libp2p-pubsub/pb"
	"google.golang.org/protobuf/proto"
)

func TestHelloSubscriptionsAreChunked(t *testing.T) {
	const numTopics = 450
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	hosts := getDefaultHosts(t, 2)
	ps, err := NewGossipSub(ctx, hosts[0])
	if err != nil {
		t.Fatal(err)
	}
	want := make(map[string]bool, numTopics)
	for i := 0; i < numTopics; i++ {
		topic := fmt.Sprintf("topic-%d", i)
		if _, err := ps.Subscribe(topic); err != nil {
			t.Fatal(err)
		}
		want[topic] = true
	}

	seen := make(map[string]bool, numTopics)
	var mu sync.Mutex
	var doneOnce sync.Once
	done := make(chan struct{})
	newMockGS(ctx, t, hosts[1], func(_ func(*pb.RPC), irpc *pb.RPC) {
		subs := irpc.GetSubscriptions()
		if len(subs) == 0 {
			return
		}
		mu.Lock()
		defer mu.Unlock()
		if len(subs) > maxHelloSubscriptions {
			t.Errorf("RPC carries %d subscriptions, want at most %d", len(subs), maxHelloSubscriptions)
		}
		for _, sub := range subs {
			if seen[sub.GetTopicid()] {
				t.Errorf("duplicate subscription %q", sub.GetTopicid())
			}
			seen[sub.GetTopicid()] = true
		}
		if len(seen) == numTopics {
			doneOnce.Do(func() { close(done) })
		}
	})
	connect(t, hosts[0], hosts[1])

	select {
	case <-done:
	case <-ctx.Done():
		mu.Lock()
		defer mu.Unlock()
		t.Fatalf("timed out after %d of %d subscriptions", len(seen), numTopics)
	}
	mu.Lock()
	defer mu.Unlock()
	for topic := range seen {
		if !want[topic] {
			t.Fatalf("unexpected subscription %q", topic)
		}
	}
}

func TestSplitHelloSubscriptions(t *testing.T) {
	newHello := func(n int) *RPC {
		subs := make([]*pb.RPC_SubOpts, n)
		for i := range subs {
			subs[i] = &pb.RPC_SubOpts{Subscribe: proto.Bool(true), Topicid: proto.String(fmt.Sprintf("t%d", i))}
		}
		return &RPC{RPC: pb.RPC{
			Subscriptions: subs,
			Control:       &pb.ControlMessage{Extensions: &pb.ControlExtensions{}},
		}}
	}

	t.Run("split", func(t *testing.T) {
		cases := []struct {
			n        int
			wantLens []int
		}{
			{maxHelloSubscriptions + 1, []int{maxHelloSubscriptions, 1}},
			{2 * maxHelloSubscriptions, []int{maxHelloSubscriptions, maxHelloSubscriptions}},
			{450, []int{maxHelloSubscriptions, maxHelloSubscriptions, 50}},
		}
		for _, tc := range cases {
			rpcs := splitHelloSubscriptions(newHello(tc.n))
			if len(rpcs) != len(tc.wantLens) {
				t.Fatalf("n=%d: got %d RPCs, want %d", tc.n, len(rpcs), len(tc.wantLens))
			}
			next := 0
			for i, rpc := range rpcs {
				if len(rpc.Subscriptions) != tc.wantLens[i] {
					t.Fatalf("n=%d: RPC %d has %d subscriptions, want %d", tc.n, i, len(rpc.Subscriptions), tc.wantLens[i])
				}
				for _, sub := range rpc.Subscriptions {
					if want := fmt.Sprintf("t%d", next); sub.GetTopicid() != want {
						t.Fatalf("n=%d: got topic %q, want %q", tc.n, sub.GetTopicid(), want)
					}
					next++
				}
				if (rpc.Control != nil) != (i == 0) {
					t.Fatalf("n=%d: RPC %d: Control set = %v", tc.n, i, rpc.Control != nil)
				}
			}
		}
	})

	t.Run("unchanged", func(t *testing.T) {
		for _, n := range []int{0, 1, maxHelloSubscriptions} {
			hello := newHello(n)
			rpcs := splitHelloSubscriptions(hello)
			if len(rpcs) != 1 || rpcs[0] != hello || len(rpcs[0].Subscriptions) != n || rpcs[0].Control == nil {
				t.Fatalf("n=%d: hello was not returned unchanged as one RPC", n)
			}
		}
	})
}
