// SPDX-License-Identifier: Apache-2.0

package state

import (
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/filmil/synod/internal/constants"
	"github.com/filmil/synod/internal/identity"
	paxosv1 "github.com/filmil/synod/proto/paxos/v1"
)

func TestStoreInternalKeys(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "state-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	// Step 1: Create a store and save some keys
	s, err := NewStore(tmpDir)
	if err != nil {
		t.Fatalf("failed to create store: %v", err)
	}

	// Normal key
	if err := s.CommitKV("/normal", []byte("normal-val"), "data", 1); err != nil {
		t.Fatalf("failed to commit normal KV: %v", err)
	}

	// Internal key and persisted cluster membership
	if err := s.CommitKV("/_internal/test", []byte("internal-val"), "data", 1); err != nil {
		t.Fatalf("failed to commit internal KV: %v", err)
	}
	peers := map[string]PeerInfo{
		"agent-1": {ShortName: "Alpha", GRPCAddr: "127.0.0.1:50051"},
		"agent-2": {ShortName: "Beta", GRPCAddr: "127.0.0.1:50052"},
	}
	peersRaw, err := json.Marshal(peers)
	if err != nil {
		t.Fatalf("marshal peers: %v", err)
	}
	if err := s.CommitKV(constants.PeersKey, peersRaw, "membership", 1); err != nil {
		t.Fatalf("failed to commit peers KV: %v", err)
	}

	// Acceptor state for internal key: accept #1 then raise promise to #5 (must keep accepted #1).
	pID := &paxosv1.ProposalID{Number: 1, AgentId: "agent-1"}
	if err := s.SetAcceptedValue("/_internal/test", pID, []byte("internal-val")); err != nil {
		t.Fatalf("failed to set accepted value for internal key: %v", err)
	}
	if err := s.SetPromisedID("/_internal/test", &paxosv1.ProposalID{Number: 5, AgentId: "agent-5"}); err != nil {
		t.Fatalf("failed to raise promised ID on internal key: %v", err)
	}
	highPromise := &paxosv1.ProposalID{Number: 7, AgentId: "agent-2"}
	if err := s.SetPromisedID(constants.PeersKey+"@2", highPromise); err != nil {
		t.Fatalf("failed to set promised ID for internal peers slot: %v", err)
	}

	// Verify they are present
	val, _, version, _, err := s.GetKVEntry("/normal")
	if err != nil || string(val) != "normal-val" || version != 1 {
		t.Fatalf("failed to get normal KV: %v, val: %s, version: %d", err, string(val), version)
	}

	val, _, version, _, err = s.GetKVEntry("/_internal/test")
	if err != nil || string(val) != "internal-val" || version != 1 {
		t.Fatalf("failed to get internal KV: %v, val: %s, version: %d", err, string(val), version)
	}

	_, aID, aVal, err := s.GetAcceptorState("/_internal/test")
	if err != nil || aID.Number != 1 || string(aVal) != "internal-val" {
		t.Fatalf("failed to get internal acceptor state: %v, aID: %+v, aVal: %s", err, aID, string(aVal))
	}

	// Malformed /_internal/peers JSON is rejected without clobbering existing membership.
	if err := s.CommitKV(constants.PeersKey, []byte("{bad-json"), "membership", 2); err == nil {
		t.Fatalf("expected invalid peers JSON to be rejected")
	}

	// Update /_internal/peers to version 2 and verify live cache + sorted read APIs.
	peers["agent-2"] = PeerInfo{ShortName: "Beta2", GRPCAddr: "127.0.0.1:50062"}
	peersRaw2, err := json.Marshal(peers)
	if err != nil {
		t.Fatalf("marshal peers v2: %v", err)
	}
	if err := s.CommitKV(constants.PeersKey, peersRaw2, "membership", 2); err != nil {
		t.Fatalf("failed to commit peers KV v2: %v", err)
	}
	if st, err := s.GetKVState(); err != nil || st[constants.PeersKey] != 2 || st["/_internal/test"] != 1 {
		t.Fatalf("unexpected GetKVState before restart: err=%v state=%+v", err, st)
	}

	s.Close()

	// Step 2: Create a NEW store in the same directory
	s2, err := NewStore(tmpDir)
	if err != nil {
		t.Fatalf("failed to create second store: %v", err)
	}
	defer s2.Close()

	// Verify normal key is STILL there
	val, _, version, _, err = s2.GetKVEntry("/normal")
	if err != nil || string(val) != "normal-val" || version != 1 {
		t.Fatalf("failed to get normal KV after restart: %v, val: %s, version: %d", err, string(val), version)
	}

	// Verify internal key PERSISTS across restart
	val, _, version, _, err = s2.GetKVEntry("/_internal/test")
	if err != nil || string(val) != "internal-val" || version != 1 {
		t.Fatalf("internal KV should persist after restart: err=%v val=%q version=%d", err, string(val), version)
	}

	// Verify internal acceptor state PERSISTS across restart (including ON CONFLICT preservation).
	gotPromised, aID, aVal, err := s2.GetAcceptorState("/_internal/test")
	if err != nil || gotPromised == nil || gotPromised.Number != 5 || gotPromised.AgentId != "agent-5" ||
		aID == nil || aID.Number != 1 || aID.AgentId != "agent-1" || string(aVal) != "internal-val" {
		t.Fatalf("internal acceptor state should persist after restart: err=%v promised=%+v accepted=%+v val=%q", err, gotPromised, aID, string(aVal))
	}
	peersPromised, _, _, err := s2.GetAcceptorState(constants.PeersKey + "@2")
	if err != nil || peersPromised == nil || peersPromised.Number != 7 || peersPromised.AgentId != "agent-2" {
		t.Fatalf("internal peers promise should persist after restart: err=%v promised=%+v", err, peersPromised)
	}

	// Verify membership cache is hydrated from persisted /_internal/peers v2
	gotMembers, err := s2.GetMembers()
	if err != nil || len(gotMembers) != 2 || gotMembers["agent-1"].ShortName != "Alpha" || gotMembers["agent-2"].GRPCAddr != "127.0.0.1:50062" {
		t.Fatalf("persisted membership should be hydrated after restart: err=%v members=%+v", err, gotMembers)
	}

	// Verify GetKVState, GetAllKVs, and GetKVsByPrefix return sorted entries including /_internal.
	allKVs, err := s2.GetAllKVs()
	if err != nil || len(allKVs) != 3 || allKVs[0].Key != constants.PeersKey || allKVs[1].Key != "/_internal/test" || allKVs[2].Key != "/normal" {
		t.Fatalf("unexpected GetAllKVs after restart: err=%v entries=%+v", err, allKVs)
	}
	internalKVs, err := s2.GetKVsByPrefix("/_internal")
	if err != nil || len(internalKVs) != 2 || internalKVs[0].Key != constants.PeersKey || internalKVs[1].Key != "/_internal/test" {
		t.Fatalf("unexpected GetKVsByPrefix(/_internal) after restart: err=%v entries=%+v", err, internalKVs)
	}

	// JSON "null" normalizes to non-nil empty membership map.
	if err := s2.CommitKV(constants.PeersKey, []byte("null"), "membership", 3); err != nil {
		t.Fatalf("commit null peers: %v", err)
	}
	if err := s2.AddMember("temp", PeerInfo{ShortName: "Temp"}); err != nil {
		t.Fatalf("AddMember after null peers should not panic: %v", err)
	}

	// Deleting /_internal/peers clears membership live and after restart.
	if err := s2.CommitKV(constants.PeersKey, []byte{}, "membership", 4); err != nil {
		t.Fatalf("delete peers: %v", err)
	}
	if m, _ := s2.GetMembers(); len(m) != 0 {
		t.Fatalf("expected empty members after delete, got %+v", m)
	}
	s2.Close()

	s3, err := NewStore(tmpDir)
	if err != nil {
		t.Fatalf("reopen store after peers delete: %v", err)
	}
	defer s3.Close()
	if m, _ := s3.GetMembers(); len(m) != 0 {
		t.Fatalf("expected empty members after restart following delete, got %+v", m)
	}
}

func TestStoreExclusiveMode(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "state-exclusive-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	s1, err := NewStore(tmpDir)
	if err != nil {
		t.Fatalf("failed to create store 1: %v", err)
	}
	defer s1.Close()

	// Try to open a second store in the same directory
	// In EXCLUSIVE mode, this should fail because the first store has an exclusive lock.
	_, err = NewStore(tmpDir)
	if err == nil {
		t.Fatalf("should have failed to open second store in exclusive mode")
	}
	if !strings.Contains(err.Error(), "database is locked") {
		t.Errorf("expected 'database is locked' error, got: %v", err)
	}
}

func TestValidateKey(t *testing.T) {
	tests := []struct {
		key     string
		wantErr bool
	}{
		{"/foo", false},
		{"/foo/bar", false},
		{"/", false},
		{"/_internal/peers", false},
		{"foo", true},         // No leading slash
		{"/foo/./bar", true},  // Dot segment
		{"/foo/../bar", true}, // Dot-dot segment
		{"/foo//bar", true},   // Empty segment
		{"/foo/", false},      // Trailing slash (allowed but maybe we should decide)
	}

	for _, tt := range tests {
		err := ValidateKey(tt.key)
		if (err != nil) != tt.wantErr {
			t.Errorf("ValidateKey(%q) error = %v, wantErr %v", tt.key, err, tt.wantErr)
		}
	}
}

func TestGetKVsByPrefix(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "state-prefix-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	s, err := NewStore(tmpDir)
	if err != nil {
		t.Fatalf("failed to create store: %v", err)
	}
	defer s.Close()

	keys := []string{
		"/a/1",
		"/a/2",
		"/b/1",
		"/_internal/a/1",
		"/_internal/b/1",
	}

	for _, k := range keys {
		if err := s.CommitKV(k, []byte("val"), "data", 1); err != nil {
			t.Fatalf("failed to commit KV %s: %v", k, err)
		}
	}

	tests := []struct {
		prefix string
		want   int
	}{
		{"/a", 2},
		{"/b", 1},
		{"/_internal", 2},
		{"/_internal/a", 1},
		{"/", 5},
	}

	for _, tt := range tests {
		entries, err := s.GetKVsByPrefix(tt.prefix)
		if err != nil {
			t.Errorf("GetKVsByPrefix(%q) error = %v", tt.prefix, err)
			continue
		}
		if len(entries) != tt.want {
			t.Errorf("GetKVsByPrefix(%q) got %d entries, want %d", tt.prefix, len(entries), tt.want)
		}
	}
}

func TestCommitPeersKeySyncsMembers(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "state-members-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	s, err := NewStore(tmpDir)
	if err != nil {
		t.Fatalf("failed to create store: %v", err)
	}
	defer s.Close()

	peers := map[string]PeerInfo{
		"a1": {ShortName: "Alpha", GRPCAddr: "127.0.0.1:50051"},
		"a2": {ShortName: "Beta", GRPCAddr: "127.0.0.1:50052"},
	}
	raw, err := json.Marshal(peers)
	if err != nil {
		t.Fatalf("marshal failed: %v", err)
	}
	if err := s.CommitKV(constants.PeersKey, raw, "membership", 1); err != nil {
		t.Fatalf("CommitKV failed: %v", err)
	}

	got, err := s.GetMembers()
	if err != nil {
		t.Fatalf("GetMembers failed: %v", err)
	}
	if len(got) != 2 || got["a1"].ShortName != "Alpha" || got["a2"].GRPCAddr != "127.0.0.1:50052" {
		t.Fatalf("unexpected members map: %+v", got)
	}
}

func TestStoreSubscribeReceivesCommits(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "state-watch-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	s, err := NewStore(tmpDir)
	if err != nil {
		t.Fatalf("failed to create store: %v", err)
	}
	defer s.Close()

	ch, unsub := s.Subscribe("/tns/")
	defer unsub()

	if err := s.CommitKV("/other/key", []byte("ignore"), "data", 1); err != nil {
		t.Fatalf("CommitKV failed: %v", err)
	}
	if err := s.CommitKV("/tns/prod/alex/orders/0", []byte("10.0.0.1:9000"), "data", 1); err != nil {
		t.Fatalf("CommitKV failed: %v", err)
	}

	ev := <-ch
	if ev.Key != "/tns/prod/alex/orders/0" || string(ev.Value) != "10.0.0.1:9000" || ev.Version != 1 {
		t.Fatalf("unexpected watch event: %+v", ev)
	}
}

func TestCommitKV_RejectsStaleVersionRegression(t *testing.T) {
	s, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	defer s.Close()

	ch, unsub := s.Subscribe("/mono/")
	defer unsub()

	if err := s.CommitKV("/mono/k", []byte("v2"), "data", 2); err != nil {
		t.Fatalf("CommitKV v2: %v", err)
	}
	<-ch

	if err := s.CommitKV("/mono/k", []byte("stale-v1"), "data", 1); err != nil {
		t.Fatalf("CommitKV stale v1: %v", err)
	}
	if err := s.CommitKV("/mono/k", []byte("dup-v2"), "data", 2); err != nil {
		t.Fatalf("CommitKV dup v2: %v", err)
	}

	val, _, ver, del, err := s.GetKVEntry("/mono/k")
	if err != nil || string(val) != "v2" || ver != 2 || del {
		t.Fatalf("CommitKV regressed or overwrote at <= version: val=%q ver=%d del=%v err=%v", string(val), ver, del, err)
	}
	select {
	case ev := <-ch:
		t.Fatalf("unexpected watch notification for stale/duplicate commit: %+v", ev)
	default:
	}

	// Stale membership commit must not regress s.members.
	p2 := map[string]PeerInfo{"a2": {ShortName: "V2"}}
	p2Raw, _ := json.Marshal(p2)
	p1 := map[string]PeerInfo{"a1": {ShortName: "V1"}}
	p1Raw, _ := json.Marshal(p1)
	if err := s.CommitKV(constants.PeersKey, p2Raw, "membership", 2); err != nil {
		t.Fatalf("CommitKV peers v2: %v", err)
	}
	if err := s.CommitKV(constants.PeersKey, p1Raw, "membership", 1); err != nil {
		t.Fatalf("CommitKV stale peers v1: %v", err)
	}
	if m, _ := s.GetMembers(); len(m) != 1 || m["a2"].ShortName != "V2" {
		t.Fatalf("stale membership commit regressed s.members: %+v", m)
	}

	// version == 0 is rejected without firing watchers.
	if err := s.CommitKV("/mono/z", []byte("z0"), "data", 0); err == nil {
		t.Fatalf("expected CommitKV with version 0 to fail")
	}
	select {
	case ev := <-ch:
		t.Fatalf("unexpected watch notification for rejected v0 commit: %+v", ev)
	default:
	}

	// Duplicate version == 1 over existing version == 1 must not fire watchers (RowsAffected == 0).
	if err := s.CommitKV("/mono/z", []byte("z1"), "data", 1); err != nil {
		t.Fatalf("CommitKV z1: %v", err)
	}
	<-ch
	if err := s.CommitKV("/mono/z", []byte("z1-dup"), "data", 1); err != nil {
		t.Fatalf("CommitKV z1-dup: %v", err)
	}
	select {
	case ev := <-ch:
		t.Fatalf("unexpected watch notification for duplicate v1 commit: %+v", ev)
	default:
	}
}

func TestCommitKV_PropagatesEmptyValueDeletion(t *testing.T) {
	s, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	defer s.Close()

	ch, unsub := s.Subscribe("/del/")
	defer unsub()

	if err := s.CommitKV("/del/_lockable", []byte(`{"agent_id":"a"}`), "data", 1); err != nil {
		t.Fatalf("CommitKV v1: %v", err)
	}
	<-ch

	if err := s.CommitKV("/del/_lockable", []byte{}, "data", 2); err != nil {
		t.Fatalf("CommitKV delete v2: %v", err)
	}
	ev := <-ch
	if !ev.Deleted || ev.Version != 2 || len(ev.Value) != 0 {
		t.Fatalf("expected delete watch event v2, got %+v", ev)
	}

	val, _, ver, del, err := s.GetKVEntry("/del/_lockable")
	if err != nil || !del || ver != 2 || len(val) != 0 {
		t.Fatalf("expected deleted entry v2, got val=%q ver=%d del=%v err=%v", string(val), ver, del, err)
	}
	if err := s.CommitKV("/del/_lockable", []byte("resurrect-v1"), "data", 1); err != nil {
		t.Fatalf("CommitKV stale v1 after delete: %v", err)
	}
	val, _, ver, del, err = s.GetKVEntry("/del/_lockable")
	if err != nil || !del || ver != 2 || len(val) != 0 {
		t.Fatalf("stale v1 resurrected deleted key: val=%q ver=%d del=%v err=%v", string(val), ver, del, err)
	}
	// Passing nil value directly also marks deleted.
	if err := s.CommitKV("/del/nil-val", nil, "data", 1); err != nil {
		t.Fatalf("CommitKV nil delete: %v", err)
	}
	if _, _, ver, del, err := s.GetKVEntry("/del/nil-val"); err != nil || !del || ver != 1 {
		t.Fatalf("expected nil CommitKV to record deleted=true v1, got ver=%d del=%v err=%v", ver, del, err)
	}
}

func TestSetAcceptedValue_PreservesHigherPromisedID(t *testing.T) {
	s, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	defer s.Close()

	key := "/p2b/slot@1"
	high := &paxosv1.ProposalID{Number: 10, AgentId: "z"}
	low := &paxosv1.ProposalID{Number: 2, AgentId: "a"}
	mid := &paxosv1.ProposalID{Number: 5, AgentId: "m"}
	higherA := &paxosv1.ProposalID{Number: 12, AgentId: "a"}
	higherB := &paxosv1.ProposalID{Number: 12, AgentId: "b"}

	// Validation error paths.
	if err := s.SetPromisedID(key, nil); err == nil {
		t.Fatalf("expected error for nil promised ProposalID")
	}
	if err := s.SetPromisedID(key, &paxosv1.ProposalID{Number: uint64(math.MaxInt64) + 1}); err == nil {
		t.Fatalf("expected overflow error for promised ProposalID")
	}
	if err := s.SetAcceptedValue(key, nil, []byte("x")); err == nil {
		t.Fatalf("expected error for nil accepted ProposalID")
	}
	if err := s.SetAcceptedValue(key, &paxosv1.ProposalID{Number: uint64(math.MaxInt64) + 1}, []byte("x")); err == nil {
		t.Fatalf("expected overflow error for accepted ProposalID")
	}

	if err := s.SetPromisedID(key, high); err != nil {
		t.Fatalf("SetPromisedID high: %v", err)
	}
	// Lower SetPromisedID and lower SetAcceptedValue must both be no-ops (P2b).
	if err := s.SetPromisedID(key, low); err != nil {
		t.Fatalf("SetPromisedID low: %v", err)
	}
	if err := s.SetAcceptedValue(key, low, []byte("low-val")); err != nil {
		t.Fatalf("SetAcceptedValue low: %v", err)
	}
	if err := s.SetAcceptedValue(key, mid, []byte("mid-val")); err != nil {
		t.Fatalf("SetAcceptedValue mid: %v", err)
	}
	promised, accepted, val, err := s.GetAcceptorState(key)
	if err != nil {
		t.Fatalf("GetAcceptorState: %v", err)
	}
	if promised == nil || promised.Number != 10 || promised.AgentId != "z" {
		t.Fatalf("promised_id regressed: got %+v, want {10, z}", promised)
	}
	if accepted != nil || val != nil {
		t.Fatalf("P2b violated: accepted lower proposal below promised #10: id=%+v val=%q", accepted, string(val))
	}

	// Equal to promised_id IS accepted, and duplicate equal ProposalID cannot equivocate.
	if err := s.SetAcceptedValue(key, high, []byte("val-10")); err != nil {
		t.Fatalf("SetAcceptedValue high: %v", err)
	}
	if err := s.SetAcceptedValue(key, high, []byte("equivocate")); err != nil {
		t.Fatalf("SetAcceptedValue dup high: %v", err)
	}
	promised, accepted, val, err = s.GetAcceptorState(key)
	if err != nil || promised.Number != 10 || accepted.Number != 10 || string(val) != "val-10" {
		t.Fatalf("equal-ballot check failed: promised=%+v accepted=%+v val=%q err=%v", promised, accepted, string(val), err)
	}

	// Strictly higher ProposalID (including AgentId tie-break) advances both promised and accepted.
	if err := s.SetAcceptedValue(key, higherA, []byte("val-12a")); err != nil {
		t.Fatalf("SetAcceptedValue higherA: %v", err)
	}
	if err := s.SetAcceptedValue(key, higherB, []byte("val-12b")); err != nil {
		t.Fatalf("SetAcceptedValue higherB: %v", err)
	}
	promised, accepted, val, err = s.GetAcceptorState(key)
	if err != nil || promised.Number != 12 || promised.AgentId != "b" || accepted.Number != 12 || accepted.AgentId != "b" || string(val) != "val-12b" {
		t.Fatalf("AgentId tie-break failed: promised=%+v accepted=%+v val=%q err=%v", promised, accepted, string(val), err)
	}
}

func TestGetKVEntriesByPrefix_TombstonesAndFFUpperBound(t *testing.T) {
	s, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	defer s.Close()

	if err := s.CommitKV("/p/live", []byte("v1"), "data", 1); err != nil {
		t.Fatalf("CommitKV live: %v", err)
	}
	if err := s.CommitKV("/p/del", []byte("old"), "data", 1); err != nil {
		t.Fatalf("CommitKV del v1: %v", err)
	}
	if err := s.CommitKV("/p/del", nil, "data", 2); err != nil {
		t.Fatalf("CommitKV del v2 tombstone: %v", err)
	}
	if err := s.CommitKV("/q/other", []byte("x"), "data", 1); err != nil {
		t.Fatalf("CommitKV other: %v", err)
	}

	liveOnly, err := s.GetKVsByPrefix("/p/")
	if err != nil || len(liveOnly) != 1 || liveOnly[0].Key != "/p/live" {
		t.Fatalf("GetKVsByPrefix expected only /p/live, got %+v (err=%v)", liveOnly, err)
	}
	withDel, err := s.GetKVEntriesByPrefix("/p/", true)
	if err != nil || len(withDel) != 2 || withDel[0].Key != "/p/del" || !withDel[0].Deleted || withDel[0].Version != 2 {
		t.Fatalf("GetKVEntriesByPrefix(includeDeleted=true) unexpected result: %+v (err=%v)", withDel, err)
	}

	// Trailing 0xFF byte must not wrap around to 0x00 and miss matching keys,
	// while keys at/above the computed upper bound must be excluded. Invalid
	// UTF-8 keys are rejected by ValidateKey on CommitKV, so test CommitKV with
	// valid UTF-8 and verify prefixUpperBound directly on raw 0xFF bytes.
	utf8Prefix := "/a\u00ff\u00ff"
	if err := s.CommitKV(utf8Prefix+"/k", []byte("ok"), "data", 1); err != nil {
		t.Fatalf("CommitKV utf8 live: %v", err)
	}
	if err := s.CommitKV(utf8Prefix+"/d", nil, "data", 2); err != nil {
		t.Fatalf("CommitKV utf8 tombstone: %v", err)
	}
	if err := s.CommitKV("/b/x", []byte("outside"), "data", 1); err != nil {
		t.Fatalf("CommitKV outside upper bound: %v", err)
	}
	utf8Entries, err := s.GetKVEntriesByPrefix(utf8Prefix, true)
	if err != nil || len(utf8Entries) != 2 {
		t.Fatalf("expected 2 entries for utf8 prefix, got %+v (err=%v)", utf8Entries, err)
	}
	ffPrefix := "/a\xff\xff"
	if err := s.CommitKV(ffPrefix+"/k", []byte("bad"), "data", 1); err == nil {
		t.Fatalf("expected CommitKV to reject invalid UTF-8 key %q", ffPrefix+"/k")
	}
	if bound, ok := prefixUpperBound("/\xfe"); !ok || bound != "/\xff" {
		t.Fatalf("prefixUpperBound(\"/\\xfe\") = (%q, %v), want (\"/\\xff\", true)", bound, ok)
	}
	if bound, ok := prefixUpperBound(ffPrefix); !ok || bound != "/b" {
		t.Fatalf("prefixUpperBound(%q) = (%q, %v), want (\"/b\", true)", ffPrefix, bound, ok)
	}
	if _, ok := prefixUpperBound("\xff\xff"); ok {
		t.Fatalf("expected prefixUpperBound of all-0xFF string to return ok=false")
	}
	if _, ok := prefixUpperBound(""); ok {
		t.Fatalf("expected prefixUpperBound of empty string to return ok=false")
	}
}

func TestStoreWALAndAtomicAcceptorLogging(t *testing.T) {
	s, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	defer s.Close()

	var lockingMode string
	if err := s.db.QueryRow("PRAGMA locking_mode;").Scan(&lockingMode); err != nil {
		t.Fatalf("PRAGMA locking_mode: %v", err)
	}
	if strings.ToLower(lockingMode) != "exclusive" {
		t.Fatalf("locking_mode = %q, want exclusive", lockingMode)
	}
	var journalMode string
	if err := s.db.QueryRow("PRAGMA journal_mode;").Scan(&journalMode); err != nil {
		t.Fatalf("PRAGMA journal_mode: %v", err)
	}
	if strings.ToLower(journalMode) != "wal" {
		t.Fatalf("journal_mode = %q, want wal", journalMode)
	}
	var syncMode int
	if err := s.db.QueryRow("PRAGMA synchronous;").Scan(&syncMode); err != nil {
		t.Fatalf("PRAGMA synchronous: %v", err)
	}
	if syncMode != 2 {
		t.Fatalf("synchronous = %d, want 2 (FULL)", syncMode)
	}

	// Validation errors fail cleanly without inserting message_log rows.
	if err := s.SetPromisedIDAndLog("bad-key", &paxosv1.ProposalID{Number: 1}, "Prepare", "a", "b", []byte("req"), []byte("resp")); err == nil {
		t.Fatalf("expected invalid key error from SetPromisedIDAndLog")
	}
	if err := s.SetPromisedIDAndLog("/wal/k@1", nil, "Prepare", "a", "b", []byte("req"), []byte("resp")); err == nil {
		t.Fatalf("expected nil ProposalID error from SetPromisedIDAndLog")
	}
	if err := s.SetAcceptedValueAndLog("/wal/k@1", &paxosv1.ProposalID{Number: uint64(math.MaxInt64) + 1}, []byte("v"), "Accept", "a", "b", []byte("req"), []byte("resp")); err == nil {
		t.Fatalf("expected overflow error from SetAcceptedValueAndLog")
	}
	if msgs, err := s.GetRecentMessages(10); err != nil || len(msgs) != 0 {
		t.Fatalf("expected 0 message_log entries after validation errors, got %d (err=%v)", len(msgs), err)
	}

	// Inject a mid-transaction SQL failure on message_log and confirm
	// acceptor_state writes roll back atomically for both helpers.
	if _, err := s.db.Exec(`
		CREATE TRIGGER fail_msg_log BEFORE INSERT ON message_log
		BEGIN
			SELECT RAISE(ABORT, 'injected log failure');
		END;`); err != nil {
		t.Fatalf("create trigger: %v", err)
	}
	pRollback := &paxosv1.ProposalID{Number: 9, AgentId: "rb"}
	if err := s.SetPromisedIDAndLog("/wal/rb@1", pRollback, "Prepare", "s", "r", []byte(`{}`), []byte(`{}`)); err == nil {
		t.Fatalf("expected SetPromisedIDAndLog to fail under message_log trigger")
	}
	if err := s.SetAcceptedValueAndLog("/wal/rb@1", pRollback, []byte("lost"), "Accept", "s", "r", []byte(`{}`), []byte(`{}`)); err == nil {
		t.Fatalf("expected SetAcceptedValueAndLog to fail under message_log trigger")
	}
	if gotP, gotA, gotVal, err := s.GetAcceptorState("/wal/rb@1"); err != nil || gotP != nil || gotA != nil || len(gotVal) != 0 {
		t.Fatalf("expected acceptor_state rollback on message_log failure, got promised=%+v accepted=%+v val=%q err=%v",
			gotP, gotA, string(gotVal), err)
	}
	if _, err := s.db.Exec("DROP TRIGGER fail_msg_log;"); err != nil {
		t.Fatalf("drop trigger: %v", err)
	}

	p5 := &paxosv1.ProposalID{Number: 5, AgentId: "z"}
	if err := s.SetPromisedIDAndLog("/wal/k@1", p5, "Prepare", "s1", "r1", []byte(`{"p":5}`), []byte(`{"ok":true}`)); err != nil {
		t.Fatalf("SetPromisedIDAndLog p5: %v", err)
	}
	// Lower promise does not regress acceptor_state, but still records the log entry.
	p2 := &paxosv1.ProposalID{Number: 2, AgentId: "a"}
	if err := s.SetPromisedIDAndLog("/wal/k@1", p2, "Prepare", "s2", "r1", []byte(`{"p":2}`), []byte(`{"ok":false}`)); err != nil {
		t.Fatalf("SetPromisedIDAndLog p2: %v", err)
	}
	// Lower accept is ignored for acceptor_state (P2b), but logged.
	if err := s.SetAcceptedValueAndLog("/wal/k@1", p2, []byte("stale"), "Accept", "s2", "r1", []byte(`{"a":2}`), []byte(`{"ok":false}`)); err != nil {
		t.Fatalf("SetAcceptedValueAndLog p2: %v", err)
	}
	// Equal-to-promised accept updates acceptor_state and logs; duplicate equal does not equivocate.
	if err := s.SetAcceptedValueAndLog("/wal/k@1", p5, []byte("val-5"), "Accept", "s1", "r1", []byte(`{"a":5}`), []byte(`{"ok":true}`)); err != nil {
		t.Fatalf("SetAcceptedValueAndLog p5: %v", err)
	}
	if err := s.SetAcceptedValueAndLog("/wal/k@1", p5, []byte("equiv"), "Accept", "s3", "r1", []byte(`{"a":5}`), []byte(`{"ok":false}`)); err != nil {
		t.Fatalf("SetAcceptedValueAndLog dup p5: %v", err)
	}

	gotP, gotA, gotVal, err := s.GetAcceptorState("/wal/k@1")
	if err != nil {
		t.Fatalf("GetAcceptorState: %v", err)
	}
	if gotP == nil || gotP.Number != 5 || gotP.AgentId != "z" || gotA == nil || gotA.Number != 5 || string(gotVal) != "val-5" {
		t.Fatalf("unexpected acceptor state: promised=%+v accepted=%+v val=%q", gotP, gotA, string(gotVal))
	}
	msgs, err := s.GetRecentMessages(10)
	if err != nil || len(msgs) != 5 {
		t.Fatalf("expected 5 message_log entries, got %d (err=%v)", len(msgs), err)
	}
}

func TestStore_MaxAcceptorProposalNumber(t *testing.T) {
	s, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	defer s.Close()

	// Empty acceptor_state returns 0.
	if got, err := s.MaxAcceptorProposalNumber(); err != nil || got != 0 {
		t.Fatalf("expected 0 on empty store, got %d (err=%v)", got, err)
	}

	// Tracks max across promised_id_num and accepted_id_num on distinct keys.
	if err := s.SetPromisedID("/m/a@1", &paxosv1.ProposalID{Number: 17, AgentId: "a"}); err != nil {
		t.Fatalf("SetPromisedID: %v", err)
	}
	if got, err := s.MaxAcceptorProposalNumber(); err != nil || got != 17 {
		t.Fatalf("expected 17 after SetPromisedID, got %d (err=%v)", got, err)
	}
	if err := s.SetAcceptedValue("/m/b@1", &paxosv1.ProposalID{Number: 42, AgentId: "b"}, []byte("v")); err != nil {
		t.Fatalf("SetAcceptedValue: %v", err)
	}
	if got, err := s.MaxAcceptorProposalNumber(); err != nil || got != 42 {
		t.Fatalf("expected 42 after SetAcceptedValue, got %d (err=%v)", got, err)
	}

	// Verify promised_id_num and accepted_id_num are both inspected independently.
	if _, err := s.db.Exec(`INSERT INTO acceptor_state (key, promised_id_num, promised_id_agent, accepted_id_num, accepted_id_agent) VALUES ('/m/acc-hi@1', 10, 'a', 55, 'b')`); err != nil {
		t.Fatalf("insert accepted > promised row: %v", err)
	}
	if got, err := s.MaxAcceptorProposalNumber(); err != nil || got != 55 {
		t.Fatalf("expected 55 from accepted_id_num, got %d (err=%v)", got, err)
	}
	if _, err := s.db.Exec(`INSERT INTO acceptor_state (key, promised_id_num, promised_id_agent, accepted_id_num, accepted_id_agent) VALUES ('/m/prom-hi@1', 77, 'a', 20, 'b')`); err != nil {
		t.Fatalf("insert promised > accepted row: %v", err)
	}
	if got, err := s.MaxAcceptorProposalNumber(); err != nil || got != 77 {
		t.Fatalf("expected 77 from promised_id_num, got %d (err=%v)", got, err)
	}

	// Negative legacy SQLite values clamp to 0 when no positive rows exist.
	if _, err := s.db.Exec(`DELETE FROM acceptor_state`); err != nil {
		t.Fatalf("clear acceptor_state: %v", err)
	}
	if _, err := s.db.Exec(`INSERT INTO acceptor_state (key, promised_id_num, promised_id_agent, accepted_id_num, accepted_id_agent) VALUES ('/m/neg@1', -5, 'a', -9, 'b')`); err != nil {
		t.Fatalf("insert negative row: %v", err)
	}
	if got, err := s.MaxAcceptorProposalNumber(); err != nil || got != 0 {
		t.Fatalf("expected negative legacy values to clamp to 0, got %d (err=%v)", got, err)
	}

	// Closed store returns an error.
	_ = s.Close()
	if _, err := s.MaxAcceptorProposalNumber(); err == nil {
		t.Fatalf("expected error on closed store")
	}
}

func TestStore_SubscribeWithOverflowSignalsWhenFull(t *testing.T) {
	s, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	defer s.Close()

	events, overflow, cancel := s.SubscribeWithOverflow("/ovf/")
	defer cancel()

	// Writes outside the subscribed prefix must not signal overflow or fill events.
	for i := 0; i < defaultWatchBufferSize+10; i++ {
		if err := s.CommitKV(fmt.Sprintf("/other/k%03d", i), []byte("v"), "data", 1); err != nil {
			t.Fatalf("CommitKV other %d: %v", i, err)
		}
	}
	select {
	case <-overflow:
		t.Fatalf("non-matching prefix unexpectedly signaled overflow")
	default:
	}

	// Exceed defaultWatchBufferSize (256) without reading events.
	total := defaultWatchBufferSize + 20
	for i := 0; i < total; i++ {
		if err := s.CommitKV(fmt.Sprintf("/ovf/k%03d", i), []byte("v"), "data", 1); err != nil {
			t.Fatalf("CommitKV %d: %v", i, err)
		}
	}

	select {
	case <-overflow:
	case <-time.After(2 * time.Second):
		t.Fatalf("expected overflow channel signal after exceeding %d buffered events", defaultWatchBufferSize)
	}

	// Draining events returns exactly defaultWatchBufferSize buffered entries.
	got := 0
drainFirst:
	for {
		select {
		case _, ok := <-events:
			if !ok {
				t.Fatalf("events channel closed unexpectedly before cancel")
			}
			got++
		default:
			break drainFirst
		}
	}
	if got != defaultWatchBufferSize {
		t.Fatalf("expected %d buffered events, got %d", defaultWatchBufferSize, got)
	}

	// A second burst after draining both events and overflow re-signals overflow.
	for i := 0; i < total; i++ {
		if err := s.CommitKV(fmt.Sprintf("/ovf/b%03d", i), []byte("v2"), "data", 1); err != nil {
			t.Fatalf("CommitKV second burst %d: %v", i, err)
		}
	}
	select {
	case <-overflow:
	case <-time.After(2 * time.Second):
		t.Fatalf("expected overflow channel to re-signal on second burst")
	}

	// cancel() closes events idempotently while leaving overflow open.
	cancel()
	cancel()
	drainCancel:
	for {
		select {
		case _, ok := <-events:
			if !ok {
				break drainCancel
			}
		case <-time.After(time.Second):
			t.Fatalf("expected events channel closed after cancel")
		}
	}
	select {
	case <-overflow:
		t.Fatalf("expected overflow channel to remain open (not closed) after cancel")
	default:
	}

	// Standard Subscribe keeps working without returning an overflow channel.
	subCh, subCancel := s.Subscribe("/sub/")
	defer subCancel()
	if err := s.CommitKV("/sub/a", []byte("1"), "data", 1); err != nil {
		t.Fatalf("CommitKV /sub/a: %v", err)
	}
	select {
	case ev := <-subCh:
		if ev.Key != "/sub/a" {
			t.Fatalf("unexpected Subscribe event: %+v", ev)
		}
	case <-time.After(time.Second):
		t.Fatalf("expected Subscribe event for /sub/a")
	}
}

func TestNewStore_RejectsSymlinksAndEnforcesRestrictiveModes(t *testing.T) {
	root := t.TempDir()
	realDir := filepath.Join(root, "real")
	_ = os.Mkdir(realDir, 0o700)
	linkDir := filepath.Join(root, "link")
	_ = os.Symlink(realDir, linkDir)
	if s, err := NewStore(filepath.Join(linkDir, "state")); err == nil {
		s.Close()
		t.Fatalf("expected NewStore to reject symlinked grandparent")
	}

	openDir := filepath.Join(root, "open")
	_ = os.Mkdir(openDir, 0o777)
	_ = os.Chmod(openDir, 0o777)
	if s, err := NewStore(openDir); err == nil {
		s.Close()
		t.Fatalf("expected NewStore to reject 0777 non-sticky stateDir")
	}

	fresh := filepath.Join(root, "fresh")
	s, err := NewStore(fresh)
	if err != nil {
		t.Fatalf("NewStore fresh failed: %v", err)
	}
	if err := s.CommitKV("/k", []byte("v"), "data", 1); err != nil {
		s.Close()
		t.Fatalf("CommitKV: %v", err)
	}
	fiDir, err := os.Stat(fresh)
	if err != nil {
		s.Close()
		t.Fatalf("stat %s: %v", fresh, err)
	}
	fiDB, err := os.Stat(filepath.Join(fresh, "paxos.db"))
	if err != nil {
		s.Close()
		t.Fatalf("stat paxos.db: %v", err)
	}
	fiWAL, walErr := os.Stat(filepath.Join(fresh, "paxos.db-wal"))
	if walErr != nil {
		s.Close()
		t.Fatalf("expected paxos.db-wal to exist after CommitKV: %v", walErr)
	}
	s.Close()
	if fiDir.Mode().Perm() != 0o700 || fiDB.Mode().Perm() != 0o600 || fiWAL.Mode().Perm() != 0o600 {
		t.Fatalf("expected dir=0700 db=0600 wal=0600, got dir=%04o db=%04o wal=%04o",
			fiDir.Mode().Perm(), fiDB.Mode().Perm(), fiWAL.Mode().Perm())
	}

	_ = os.Chmod(filepath.Join(fresh, "paxos.db"), 0o666)
	if s2, err := NewStore(fresh); err == nil {
		s2.Close()
		t.Fatalf("expected NewStore to reject 0666 paxos.db")
	}
	_ = os.Chmod(filepath.Join(fresh, "paxos.db"), 0o410)
	if s2, err := NewStore(fresh); err == nil {
		s2.Close()
		t.Fatalf("expected NewStore to reject 0410 executable paxos.db")
	}
}

func TestParsePeersMapAndStoreValidation(t *testing.T) {
	if m, err := ParsePeersMap([]byte(`null`)); err != nil || len(m) != 0 {
		t.Fatalf("ParsePeersMap(null) = (%v, %v), want empty map", m, err)
	}
	validRaw := []byte(`{"agent-1":{"short_name":"Alpha","grpc_addr":"127.0.0.1:50051","http_url":"http://127.0.0.1:8080"}}`)
	if m, err := ParsePeersMap(validRaw); err != nil || len(m) != 1 {
		t.Fatalf("ParsePeersMap valid failed: m=%v err=%v", m, err)
	}
	badMaps := []string{
		`{"agent-1":{"short_name":"Alpha","unknown":true}}`,
		`{"agent-1":{"short_name":"Alpha"}}{}`,
		`{"-bad":{"short_name":"Alpha"}}`,
		`{"agent-1":{"short_name":"bad\u001b[31m"}}`,
		`{"agent-1":{"grpc_addr":"0.0.0.0:50051"}}`,
		`{"agent-1":{"http_url":"javascript:alert(1)"}}`,
	}
	for _, raw := range badMaps {
		if _, err := ParsePeersMap([]byte(raw)); err == nil {
			t.Errorf("ParsePeersMap(%q) unexpectedly succeeded", raw)
		}
	}

	if err := ValidateKey("/_internal/peers@1"); err == nil {
		t.Fatalf("expected ValidateKey to reject '@' delimiter")
	}
	if err := ValidateSlotKey("/_internal/peers@1"); err != nil {
		t.Fatalf("expected ValidateSlotKey to accept canonical slot key: %v", err)
	}
	if err := ValidateSlotKey("/_internal/peers@01"); err == nil {
		t.Fatalf("expected ValidateSlotKey to reject leading-zero version")
	}

	s, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	defer s.Close()
	if err := s.SetShortName("ansi\x1b[31mname"); err == nil {
		t.Fatalf("expected SetShortName to reject ANSI escape")
	}
	if err := s.AddMember("-bad", PeerInfo{ShortName: "Alpha"}); err == nil {
		t.Fatalf("expected AddMember to reject invalid agent_id")
	}
	if err := s.AddMember("agent-1", PeerInfo{ShortName: "bidi\u202ename"}); err == nil {
		t.Fatalf("expected AddMember to reject BiDi short name")
	}
	if err := s.AddMember("agent-1", PeerInfo{ShortName: "Alpha", GRPCAddr: "0.0.0.0:50051"}); err == nil {
		t.Fatalf("expected AddMember to reject unspecified GRPCAddr")
	}
	if err := s.AddMember("agent-1", PeerInfo{ShortName: "Alpha", HTTPURL: "javascript:alert(1)"}); err == nil {
		t.Fatalf("expected AddMember to reject invalid HTTPURL")
	}
	if err := s.SetPromisedID("/slot/k@1", &paxosv1.ProposalID{Number: 1, AgentId: "-bad"}); err == nil {
		t.Fatalf("expected SetPromisedID to reject invalid proposal agent_id")
	}
	if err := s.SetAcceptedValue("/slot/k@1", &paxosv1.ProposalID{Number: 2, AgentId: "bad\x1b"}, []byte("v")); err == nil {
		t.Fatalf("expected SetAcceptedValue to reject invalid proposal agent_id")
	}
	if err := s.CommitKV("/slot/k@1", []byte("v"), "data", 1); err == nil {
		t.Fatalf("expected CommitKV to reject '@' in user KV key")
	}

	// ValidatePeersMap / ParsePeersMap Sybil, canonicalization, and DER cert checks.
	identA, err := identity.Generate("peer-a")
	if err != nil {
		t.Fatalf("identity.Generate: %v", err)
	}
	idA := identA.AgentID()
	derB64 := base64.StdEncoding.EncodeToString(identA.Certificate.Raw)
	pemB64 := base64.StdEncoding.EncodeToString(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: identA.Certificate.Raw}))
	trailingDER := append(append([]byte(nil), identA.Certificate.Raw...), 0x00)
	trailingB64 := base64.StdEncoding.EncodeToString(trailingDER)

	if _, err := ParsePeersMap([]byte(fmt.Sprintf(`{%q:{"short_name":"Alpha","grpc_addr":"127.0.0.1:5000","http_url":"http://127.0.0.1:8080","certificate":%q}}`, idA, derB64))); err != nil {
		t.Fatalf("expected valid canonical DER peers map to pass: %v", err)
	}
	sybilAndCertCases := []struct {
		name    string
		raw     string
		wantErr string
	}{
		{"sybil_grpc_dual_stack_loopback", `{"a":{"grpc_addr":"127.0.0.1:5000"},"b":{"grpc_addr":"[::1]:5000"}}`, "duplicate"},
		{"sybil_grpc_localhost_alias", `{"a":{"grpc_addr":"127.0.0.1:5000"},"b":{"grpc_addr":"localhost:5000"}}`, "duplicate"},
		{"sybil_grpc_exact_duplicate", `{"a":{"grpc_addr":"127.0.0.1:5000"},"b":{"grpc_addr":"127.0.0.1:5000"}}`, "duplicate"},
		{"sybil_http_alias", `{"a":{"http_url":"http://127.0.0.1:8080"},"b":{"http_url":"http://localhost:8080"}}`, "duplicate"},
		{"non_canonical_grpc", `{"a":{"grpc_addr":"[::ffff:127.0.0.1]:5000"}}`, "non-canonical"},
		{"non_canonical_http", `{"a":{"http_url":"HTTP://127.0.0.1:8080"}}`, "non-canonical"},
		{"pem_cert_rejected", fmt.Sprintf(`{%q:{"certificate":%q}}`, idA, pemB64), "canonical DER"},
		{"trailing_der_cert_rejected", fmt.Sprintf(`{%q:{"certificate":%q}}`, idA, trailingB64), "canonical DER"},
		{"cert_id_mismatch", fmt.Sprintf(`{"other-id":{"certificate":%q}}`, derB64), "does not match"},
	}
	for _, tc := range sybilAndCertCases {
		if _, err := ParsePeersMap([]byte(tc.raw)); err == nil || !strings.Contains(err.Error(), tc.wantErr) {
			t.Errorf("ParsePeersMap(%s) = %v, want error containing %q", tc.name, err, tc.wantErr)
		}
	}

	// CommitKVAndSeedAcceptor commits atomically, no-ops cleanly on stale/dup
	// versions without touching acceptor_state, and rolls back on invalid payloads.
	committed, err := s.CommitKVAndSeedAcceptor("/atomic/k", []byte("v2"), "data", 2, "/atomic/k@2", &paxosv1.ProposalID{Number: 0, AgentId: "p1"}, []byte("slot-v2"))
	if err != nil || !committed {
		t.Fatalf("CommitKVAndSeedAcceptor(new v2) = (%v, %v), want (true, nil)", committed, err)
	}
	if _, aID, aVal, gErr := s.GetAcceptorState("/atomic/k@2"); gErr != nil || aID == nil || aID.Number != 0 || string(aVal) != "slot-v2" {
		t.Fatalf("expected seeded acceptor_state /atomic/k@2, got aID=%+v val=%q err=%v", aID, aVal, gErr)
	}
	// Stale/equal version returns (false, nil) without overwriting acceptor_state.
	committed, err = s.CommitKVAndSeedAcceptor("/atomic/k", []byte("stale"), "data", 2, "/atomic/k@2", &paxosv1.ProposalID{Number: 5, AgentId: "p2"}, []byte("clobber"))
	if err != nil || committed {
		t.Fatalf("CommitKVAndSeedAcceptor(dup v2) = (%v, %v), want (false, nil)", committed, err)
	}
	if _, aID, aVal, gErr := s.GetAcceptorState("/atomic/k@2"); gErr != nil || aID == nil || aID.Number != 0 || string(aVal) != "slot-v2" {
		t.Fatalf("stale CommitKVAndSeedAcceptor clobbered acceptor_state: aID=%+v val=%q err=%v", aID, aVal, gErr)
	}
	// Invalid payload fails before writing kv_store or acceptor_state.
	if committed, err := s.CommitKVAndSeedAcceptor(constants.PeersKey, []byte("{bad"), "membership", 99, constants.PeersKey+"@99", &paxosv1.ProposalID{Number: 0, AgentId: "p1"}, []byte("{bad")); err == nil || committed {
		t.Fatalf("expected invalid CommitKVAndSeedAcceptor to fail, got (%v, %v)", committed, err)
	}
	if pID, aID, aVal, gErr := s.GetAcceptorState(constants.PeersKey + "@99"); gErr != nil || pID != nil || aID != nil || len(aVal) != 0 {
		t.Fatalf("invalid CommitKVAndSeedAcceptor mutated acceptor_state: p=%+v a=%+v v=%q err=%v", pID, aID, aVal, gErr)
	}
	// P2b: advancing kv_store to v3 never overwrites higher promised/accepted ballot 5/p1.
	if err := s.SetAcceptedValue("/p2b/k@3", &paxosv1.ProposalID{Number: 5, AgentId: "p1"}, []byte("real-5")); err != nil {
		t.Fatalf("SetAcceptedValue: %v", err)
	}
	if committed, err := s.CommitKVAndSeedAcceptor("/p2b/k", []byte("v3"), "data", 3, "/p2b/k@3", &paxosv1.ProposalID{Number: 0, AgentId: "p2"}, []byte("seed-0")); err != nil || !committed {
		t.Fatalf("CommitKVAndSeedAcceptor(p2b advance) = (%v, %v), want (true, nil)", committed, err)
	}
	if _, aID, aVal, gErr := s.GetAcceptorState("/p2b/k@3"); gErr != nil || aID == nil || aID.Number != 5 || aID.AgentId != "p1" || string(aVal) != "real-5" {
		t.Fatalf("expected higher ballot 5/p1 preserved, got aID=%+v val=%q err=%v", aID, aVal, gErr)
	}
	// Equal promised ballot with no accepted ballot allows seeding.
	if err := s.SetPromisedID("/p2b-eq/k@1", &paxosv1.ProposalID{Number: 5, AgentId: "p1"}); err != nil {
		t.Fatalf("SetPromisedID: %v", err)
	}
	if committed, err := s.CommitKVAndSeedAcceptor("/p2b-eq/k", []byte("v1"), "data", 1, "/p2b-eq/k@1", &paxosv1.ProposalID{Number: 5, AgentId: "p1"}, []byte("eq-seed")); err != nil || !committed {
		t.Fatalf("CommitKVAndSeedAcceptor(equal promise) = (%v, %v), want (true, nil)", committed, err)
	}
	if _, aID, aVal, gErr := s.GetAcceptorState("/p2b-eq/k@1"); gErr != nil || aID == nil || aID.Number != 5 || string(aVal) != "eq-seed" {
		t.Fatalf("expected equal promised ballot seeded, got aID=%+v val=%q err=%v", aID, aVal, gErr)
	}
	// Slot key binding and slotID validation errors.
	badSeeds := []struct {
		name    string
		slotKey string
		slotID  *paxosv1.ProposalID
	}{
		{"mismatched_slot_key", "/other@1", &paxosv1.ProposalID{Number: 0, AgentId: "p1"}},
		{"invalid_slot_key", "relative@1", &paxosv1.ProposalID{Number: 0, AgentId: "p1"}},
		{"nil_slot_id", "/badseed/k@1", nil},
		{"overflow_slot_id", "/badseed/k@1", &paxosv1.ProposalID{Number: uint64(math.MaxInt64) + 1, AgentId: "p1"}},
		{"bad_slot_agent_id", "/badseed/k@1", &paxosv1.ProposalID{Number: 0, AgentId: "-bad"}},
	}
	for _, tc := range badSeeds {
		if committed, err := s.CommitKVAndSeedAcceptor("/badseed/k", []byte("v"), "data", 1, tc.slotKey, tc.slotID, []byte("s")); err == nil || committed {
			t.Errorf("CommitKVAndSeedAcceptor(%s) = (%v, %v), want error", tc.name, committed, err)
		}
	}

	// CommitKV enforces version >= 1 and strict valType binding.
	badCommits := []struct {
		name    string
		key     string
		val     []byte
		valType string
		ver     uint64
	}{
		{"version_zero_data", "/k", []byte("v"), "data", 0},
		{"version_zero_peers", constants.PeersKey, []byte(`{}`), "membership", 0},
		{"membership_type_on_data_key", "/evil/k", []byte(`{}`), "membership", 1},
		{"data_type_on_peers_key", constants.PeersKey, []byte(`{}`), "data", 1},
		{"empty_type", "/k", []byte("v"), "", 1},
		{"unknown_type", "/k", []byte("v"), "other", 1},
	}
	for _, tc := range badCommits {
		if err := s.CommitKV(tc.key, tc.val, tc.valType, tc.ver); err == nil {
			t.Errorf("CommitKV(%s) unexpectedly succeeded", tc.name)
		}
	}
}
