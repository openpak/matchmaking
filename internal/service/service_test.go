package service

import (
	"context"
	"errors"
	"testing"

	"github.com/openpak/matchmaking/internal/hub"
	"github.com/openpak/matchmaking/internal/store"
	pb "github.com/openpak/matchmaking/proto/openpak/matchmaking/v1"
)

func TestServiceKickEmitsEventOnlyOnAuthorizedKick(t *testing.T) {
	const (
		sid   = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
		alice = "11111111-1111-1111-1111-111111111111"
		bob   = "22222222-2222-2222-2222-222222222222"
	)

	h := hub.New()
	sub := h.Subscribe([]string{alice, bob})
	defer h.Unsubscribe(sub)

	// Unauthorized kick (store rejects ownership inside transaction): no event emitted.
	svc := &Service{
		Hub: h,
		kickFn: func(context.Context, string, string, string) (*store.LeaveResult, error) {
			return nil, store.ErrNotOwner
		},
	}
	if _, err := svc.Kick(context.Background(), sid, bob, alice); !errors.Is(err, store.ErrNotOwner) {
		t.Fatalf("expected ErrNotOwner, got %v", err)
	}
	select {
	case ev := <-sub.C:
		t.Fatalf("unexpected event on rejected kick: %+v", ev)
	default:
	}

	// Authorized kick: emits MEMBER_LEFT with reason "kicked" to remaining members and kicked member.
	remaining := &pb.Session{
		Id:       sid,
		OwnerId:  alice,
		Revision: 2,
		Members:  []*pb.Member{{AccountId: alice, MemberNo: 1, IsOwner: true}},
	}
	svc.kickFn = func(context.Context, string, string, string) (*store.LeaveResult, error) {
		return &store.LeaveResult{Account: bob, Left: true, MemberNo: 2, Session: remaining}, nil
	}
	resp, err := svc.Kick(context.Background(), sid, bob, alice)
	if err != nil {
		t.Fatalf("Kick: %v", err)
	}
	if resp.GetSession().GetId() != sid || len(resp.GetSession().GetMembers()) != 1 {
		t.Fatalf("unexpected session: %+v", resp.GetSession())
	}
	seen := map[string]bool{}
	for i := 0; i < 2; i++ {
		select {
		case ev := <-sub.C:
			if ev.Type != pb.EventType_EVENT_TYPE_MEMBER_LEFT || ev.AccountId != bob || ev.MemberNo != 2 || ev.Text != "kicked" {
				t.Fatalf("unexpected event: %+v", ev)
			}
			seen[ev.To] = true
		default:
			t.Fatalf("expected 2 events, got %d", i)
		}
	}
	if !seen[alice] || !seen[bob] {
		t.Fatalf("expected kick event for both alice and bob, got %v", seen)
	}
}
