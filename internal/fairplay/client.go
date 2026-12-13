// SPDX-License-Identifier: AGPL-3.0-only
// Package fairplay is the bounded server-to-server adapter for Pakka.
package fairplay

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"os"
	"time"
)

type Player struct{ Account, Name string }
type Request struct {
	Op, Account, Title, Board, Kind, Reason, Session string
	Value                                            int64
	Players                                          []Player
}
type Result struct {
	Hold, Restricted, Flag, Enforce bool
	Cases                           []struct {
		Account string
		Until   time.Time
	}
}

func Enabled() bool { return os.Getenv("FAIRPLAY_URL") != "" && os.Getenv("FAIRPLAY_INGEST_KEY") != "" }
func Check(ctx context.Context, q Request) (Result, bool) {
	var out Result
	if !Enabled() {
		return out, false
	}
	if q.Op == "" {
		q.Op = "check"
	}
	ctx, cancel := context.WithTimeout(ctx, 750*time.Millisecond)
	defer cancel()
	raw, err := json.Marshal(q)
	if err != nil {
		return out, false
	}
	req, err := http.NewRequestWithContext(ctx, "POST", os.Getenv("FAIRPLAY_URL"), bytes.NewReader(raw))
	if err != nil {
		return out, false
	}
	req.Header.Set("Authorization", "Bearer "+os.Getenv("FAIRPLAY_INGEST_KEY"))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return out, false
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 || json.NewDecoder(resp.Body).Decode(&out) != nil {
		return Result{}, false
	}
	return out, true
}
