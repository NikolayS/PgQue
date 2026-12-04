// pgque-go -- Go client for PgQue
// Copyright 2026 Nikolay Samokhvalov. Apache-2.0 license.

package pgque

import (
	"encoding/json"
	"testing"
	"time"
)

func TestPageFailureUsesSQLContractNames(t *testing.T) {
	delay := int32(7)
	reason := "later"
	b, err := json.Marshal([]PageFailure{{MsgID: "9223372036854775807", RetryAfterSeconds: &delay, Reason: &reason}})
	if err != nil {
		t.Fatal(err)
	}
	want := `[{"msg_id":"9223372036854775807","retry_after_seconds":7,"reason":"later"}]`
	if string(b) != want {
		t.Fatalf("got %s want %s", b, want)
	}
}

func TestPageLeaseIntervalPreservesDuration(t *testing.T) {
	got := durationInterval(1250 * time.Millisecond)
	if !got.Valid || got.Microseconds != 1250000 {
		t.Fatalf("unexpected interval: %#v", got)
	}
}

func TestPageLeaseIntervalSubMicrosecondRoundsUp(t *testing.T) {
	got := durationInterval(500 * time.Nanosecond)
	if !got.Valid || got.Microseconds != 1 {
		t.Fatalf("sub-microsecond positive duration must round up to 1us, got %#v", got)
	}
}

func TestEqualTimePtrHandlesDifferentLocations(t *testing.T) {
	tUTC := time.Date(2026, 11, 22, 12, 0, 0, 0, time.UTC)
	tEST := tUTC.In(time.FixedZone("EST", -5*3600))
	if !equalTimePtr(&tUTC, &tEST) {
		t.Fatalf("equalTimePtr must treat equal instants in different locations as equal")
	}
}
