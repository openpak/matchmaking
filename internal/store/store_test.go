package store

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	pb "github.com/openpak/matchmaking/proto/openpak/matchmaking/v1"
)

const (
	testSID   = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
	testAlice = "11111111-1111-1111-1111-111111111111"
	testBob   = "22222222-2222-2222-2222-222222222222"
	testCarol = "33333333-3333-3333-3333-333333333333"
)

type fakeRow struct {
	vals []any
	err  error
}

func (r fakeRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	if len(dest) != len(r.vals) {
		return fmt.Errorf("scan len %d != %d", len(dest), len(r.vals))
	}
	for i := range dest {
		if err := assignValue(dest[i], r.vals[i]); err != nil {
			return fmt.Errorf("col %d: %w", i, err)
		}
	}
	return nil
}

type fakeRows struct {
	pgx.Rows
	rows [][]any
	idx  int
	err  error
}

func (r *fakeRows) Close()                                       {}
func (r *fakeRows) Err() error                                   { return r.err }
func (r *fakeRows) CommandTag() pgconn.CommandTag                { return pgconn.CommandTag{} }
func (r *fakeRows) FieldDescriptions() []pgconn.FieldDescription { return nil }
func (r *fakeRows) Next() bool {
	if r.idx >= len(r.rows) {
		return false
	}
	r.idx++
	return true
}
func (r *fakeRows) Scan(dest ...any) error {
	return fakeRow{vals: r.rows[r.idx-1]}.Scan(dest...)
}
func (r *fakeRows) Values() ([]any, error) { return r.rows[r.idx-1], nil }
func (r *fakeRows) RawValues() [][]byte    { return nil }
func (r *fakeRows) Conn() *pgx.Conn        { return nil }

func assignValue(dst, src any) error {
	switch d := dst.(type) {
	case *string:
		*d = src.(string)
	case **string:
		if src == nil {
			*d = nil
		} else {
			v := src.(string)
			*d = &v
		}
	case *int:
		*d = src.(int)
	case *uint32:
		*d = src.(uint32)
	case *bool:
		*d = src.(bool)
	case *[]byte:
		*d = src.([]byte)
	case *time.Time:
		*d = src.(time.Time)
	case *map[string]attrJSON:
		*d = src.(map[string]attrJSON)
	case *[]*endpointJSON:
		*d = src.([]*endpointJSON)
	case *[]searchMemberSummary:
		*d = src.([]searchMemberSummary)
	default:
		return fmt.Errorf("unsupported dest %T", dst)
	}
	return nil
}

type fakeTx struct {
	sessRow    fakeRow
	memberRows [][]any
	queries    []string
	execs      []string
	onLock     func() // optional hook invoked when FOR UPDATE runs to simulate concurrent owner transfer
}

func (f *fakeTx) QueryRow(_ context.Context, sql string, _ ...any) pgx.Row {
	f.queries = append(f.queries, sql)
	if strings.Contains(sql, "FOR UPDATE") && f.onLock != nil {
		f.onLock()
	}
	return f.sessRow
}

func (f *fakeTx) Query(_ context.Context, sql string, _ ...any) (pgx.Rows, error) {
	f.queries = append(f.queries, sql)
	return &fakeRows{rows: f.memberRows}, nil
}

func (f *fakeTx) Exec(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
	f.execs = append(f.execs, sql)
	return pgconn.NewCommandTag("OK 1"), nil
}

func sessionRowVals(owner string) []any {
	now := time.Now().UTC().Truncate(time.Millisecond)
	return []any{
		testSID, "terraria", "np", "room", nil, "", owner,
		8, true, false, false, true, "",
		map[string]attrJSON{"mode": {T: int32(pb.AttrType_ATTR_TYPE_INT), I: 1, X: true}},
		[]byte("secret-blob"), 3, 300, 1, now, now,
	}
}

func memberRowVals(account string, no uint32, eps []*endpointJSON) []any {
	now := time.Now().UTC().Truncate(time.Millisecond)
	return []any{account, no, "Player", "np", map[string]attrJSON{}, []byte{}, eps, now}
}

func TestKickOwnershipCheckedInsideTx(t *testing.T) {
	ctx := context.Background()

	t.Run("rejects ex-owner after concurrent ownership transfer under row lock", func(t *testing.T) {
		ft := &fakeTx{
			sessRow: fakeRow{vals: sessionRowVals(testAlice)},
			memberRows: [][]any{
				memberRowVals(testAlice, 1, nil),
				memberRowVals(testBob, 2, nil),
				memberRowVals(testCarol, 3, nil),
			},
		}
		// Simulate ownership transferring from Alice to Bob before the FOR UPDATE row lock reads the session.
		ft.onLock = func() {
			ft.sessRow = fakeRow{vals: sessionRowVals(testBob)}
		}
		st := &Store{txFn: func(_ context.Context, f func(txQuerier) error) error { return f(ft) }}

		if _, err := st.Kick(ctx, testSID, testCarol, testAlice); !errors.Is(err, ErrNotOwner) {
			t.Fatalf("expected ErrNotOwner, got %v", err)
		}
		if len(ft.execs) != 0 {
			t.Fatalf("ex-owner kick must not execute any write, got %v", ft.execs)
		}
		if len(ft.queries) == 0 || !strings.Contains(ft.queries[0], "FOR UPDATE") {
			t.Fatalf("expected FOR UPDATE lock query, got %v", ft.queries)
		}
	})

	t.Run("current owner kicks member inside single transaction", func(t *testing.T) {
		ft := &fakeTx{
			sessRow: fakeRow{vals: sessionRowVals(testAlice)},
			memberRows: [][]any{
				memberRowVals(testAlice, 1, nil),
				memberRowVals(testBob, 2, nil),
			},
		}
		st := &Store{txFn: func(_ context.Context, f func(txQuerier) error) error { return f(ft) }}

		res, err := st.Kick(ctx, testSID, testBob, testAlice)
		if err != nil {
			t.Fatalf("Kick: %v", err)
		}
		if !res.Left || res.MemberNo != 2 || res.Account != testBob || res.Session == nil {
			t.Fatalf("unexpected leave result: %+v", res)
		}
		if len(res.Session.GetMembers()) != 1 || res.Session.GetMembers()[0].GetAccountId() != testAlice {
			t.Fatalf("remaining members: %+v", res.Session.GetMembers())
		}
		if len(ft.execs) != 2 || !strings.Contains(ft.execs[0], "DELETE FROM members") || !strings.Contains(ft.execs[1], "UPDATE sessions") {
			t.Fatalf("unexpected execs: %v", ft.execs)
		}
	})

	t.Run("owner cannot kick self", func(t *testing.T) {
		ft := &fakeTx{sessRow: fakeRow{vals: sessionRowVals(testAlice)}}
		st := &Store{txFn: func(_ context.Context, f func(txQuerier) error) error { return f(ft) }}

		if _, err := st.Kick(ctx, testSID, testAlice, testAlice); !errors.Is(err, ErrInvalid) {
			t.Fatalf("expected ErrInvalid, got %v", err)
		}
		if len(ft.execs) != 0 {
			t.Fatalf("self-kick must not execute writes: %v", ft.execs)
		}
	})

	t.Run("missing session returns ErrNotFound for kick", func(t *testing.T) {
		ft := &fakeTx{sessRow: fakeRow{err: pgx.ErrNoRows}}
		st := &Store{txFn: func(_ context.Context, f func(txQuerier) error) error { return f(ft) }}

		if _, err := st.Kick(ctx, testSID, testBob, testAlice); !errors.Is(err, ErrNotFound) {
			t.Fatalf("expected ErrNotFound, got %v", err)
		}
	})

	t.Run("kicking non-member leaves session intact", func(t *testing.T) {
		ft := &fakeTx{
			sessRow:    fakeRow{vals: sessionRowVals(testAlice)},
			memberRows: [][]any{memberRowVals(testAlice, 1, nil)},
		}
		st := &Store{txFn: func(_ context.Context, f func(txQuerier) error) error { return f(ft) }}

		res, err := st.Kick(ctx, testSID, testCarol, testAlice)
		if err != nil {
			t.Fatalf("Kick non-member: %v", err)
		}
		if res.Left || res.Session == nil || len(res.Session.GetMembers()) != 1 {
			t.Fatalf("unexpected result: %+v", res)
		}
		if len(ft.execs) != 0 {
			t.Fatalf("non-member kick must not write: %v", ft.execs)
		}
	})
}

type fakeDB struct {
	hits    int
	rows    [][]any
	queries []string
}

func (d *fakeDB) QueryRow(_ context.Context, sql string, _ ...any) pgx.Row {
	d.queries = append(d.queries, sql)
	return fakeRow{vals: []any{d.hits}}
}

func (d *fakeDB) Query(_ context.Context, sql string, _ ...any) (pgx.Rows, error) {
	d.queries = append(d.queries, sql)
	return &fakeRows{rows: d.rows}, nil
}

func TestSearchExposesMemberNATSummariesWithoutHosts(t *testing.T) {
	summaries := []searchMemberSummary{
		{
			MemberNo:  1,
			AccountID: testAlice,
			Network:   "np",
			Endpoints: []endpointJSON{{K: "udp", H: "203.0.113.10", P: 3658, N: 2}},
		},
		{
			MemberNo:  2,
			AccountID: testBob,
			Network:   "np",
			Endpoints: []endpointJSON{{K: "udp", H: "198.51.100.7", P: 3658, N: 3}},
		},
		{
			MemberNo:  3,
			AccountID: testCarol,
			Network:   "np",
			Endpoints: []endpointJSON{{K: "udp", H: "192.0.2.5", P: 3658, N: 0}},
		},
	}
	row := append(sessionRowVals(testAlice), summaries)
	db := &fakeDB{hits: 1, rows: [][]any{row}}
	st := &Store{qryFn: func() dbQuerier { return db }}

	got, hits, err := st.Search(context.Background(), &pb.SearchSessionsRequest{
		Title:  &pb.TitleRef{Network: "np", Title: "terraria"},
		Viewer: testCarol,
	})
	if err != nil {
		t.Fatalf("Search: %v", err)
	}
	if hits != 1 || len(got) != 1 {
		t.Fatalf("hits=%d len=%d", hits, len(got))
	}
	sess := got[0]
	if sess.Data != nil {
		t.Fatalf("search must omit session blob")
	}
	// Backwards-compatible $members count attribute is preserved.
	var memberCount int64 = -1
	for _, a := range sess.GetAttrs() {
		if a.GetName() == "$members" {
			memberCount = a.GetIntValue()
		}
	}
	if memberCount != 3 {
		t.Fatalf("$members = %d, want 3", memberCount)
	}
	// Member summaries carry NAT types without exposing IP addresses, ports, or private data.
	if len(sess.GetMembers()) != 3 {
		t.Fatalf("members len = %d, want 3", len(sess.GetMembers()))
	}
	if m0 := sess.Members[0]; !m0.IsOwner || m0.MemberNo != 1 || len(m0.Endpoints) != 1 || m0.Endpoints[0].NatType != 2 || m0.Endpoints[0].Host != "" || m0.Endpoints[0].Port != 0 {
		t.Fatalf("unexpected member 0 summary: %+v", m0)
	}
	if m1 := sess.Members[1]; m1.IsOwner || m1.MemberNo != 2 || len(m1.Endpoints) != 1 || m1.Endpoints[0].NatType != 3 || m1.Endpoints[0].Host != "" || m1.Endpoints[0].Port != 0 {
		t.Fatalf("unexpected member 1 summary: %+v", m1)
	}
	if m2 := sess.Members[2]; len(m2.Endpoints) != 0 {
		t.Fatalf("nat=0 member should omit endpoints: %+v", m2)
	}
	if len(db.queries) < 2 || !strings.Contains(db.queries[1], "jsonb_agg") {
		t.Fatalf("expected jsonb_agg in search query: %v", db.queries)
	}
}
