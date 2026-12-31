// SPDX-License-Identifier: Apache-2.0

package server

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"html"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/filmil/synod/internal/paxos"
	"github.com/filmil/synod/internal/state"
	paxosv1 "github.com/filmil/synod/proto/paxos/v1"
)

func setupTestServer(t *testing.T) (*HTTPServer, func()) {
	stateDir, err := os.MkdirTemp("", "synod-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}

	store, err := state.NewStore(stateDir)
	if err != nil {
		t.Fatalf("failed to create store: %v", err)
	}

	agentID, _, err := store.InitializeAgentID("")
	if err != nil {
		t.Fatalf("failed to initialize agent ID: %v", err)
	}

	ident, _ := store.GetIdentity("")

	// Initialize cell
	acceptor := paxos.NewAcceptor(agentID, ident, store)
	factory := func(agentID, addr string) (paxos.PeerClient, error) {
		return nil, nil // Dummy factory
	}
	cell := paxos.NewCell(agentID, store, ident, acceptor, factory, "127.0.0.1:50101", "http://127.0.0.1:8081")

	server := NewHTTPServer(":8081", store, cell)

	cleanup := func() {
		store.Close()
		os.RemoveAll(stateDir)
	}

	return server, cleanup
}

func assertHTML(t *testing.T, body string, expectedTitle string) {
	if !strings.Contains(body, "<!doctype html>") {
		t.Errorf("expected <!doctype html>, got %v", body)
	}
	if !strings.Contains(body, expectedTitle) {
		t.Errorf("expected title %q, not found in body", expectedTitle)
	}
	if !strings.Contains(body, "</body>") {
		t.Errorf("expected </body>, got %v", body)
	}
	if !strings.Contains(body, "</html>") {
		t.Errorf("expected </html>, got %v", body)
	}
}

func TestHTTPServer_handleIndex(t *testing.T) {
	server, cleanup := setupTestServer(t)
	defer cleanup()

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	w := httptest.NewRecorder()

	server.handleIndex(w, req)

	resp := w.Result()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected status %d, got %d", http.StatusOK, resp.StatusCode)
	}

	body, _ := io.ReadAll(resp.Body)
	assertHTML(t, string(body), "<title>Status -")
	if !strings.Contains(string(body), "Agent Info") {
		t.Errorf("expected 'Agent Info' in body")
	}
}

func TestHTTPServer_handleMessages(t *testing.T) {
	server, cleanup := setupTestServer(t)
	defer cleanup()

	req := httptest.NewRequest(http.MethodGet, "/messages", nil)
	w := httptest.NewRecorder()

	server.handleMessages(w, req)

	resp := w.Result()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected status %d, got %d", http.StatusOK, resp.StatusCode)
	}

	body, _ := io.ReadAll(resp.Body)
	assertHTML(t, string(body), "<title>Messages")
	if !strings.Contains(string(body), "Recent Messages") {
		t.Errorf("expected 'Recent Messages' in body")
	}
}

func TestHTTPServer_handlePeers(t *testing.T) {
	server, cleanup := setupTestServer(t)
	defer cleanup()

	req := httptest.NewRequest(http.MethodGet, "/peers", nil)
	w := httptest.NewRecorder()

	server.handlePeers(w, req)

	resp := w.Result()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected status %d, got %d", http.StatusOK, resp.StatusCode)
	}

	body, _ := io.ReadAll(resp.Body)
	assertHTML(t, string(body), "<title>Peers")
	if !strings.Contains(string(body), "Known Peers") {
		t.Errorf("expected 'Known Peers' in body")
	}
}

func TestHTTPServer_handleStore(t *testing.T) {
	server, cleanup := setupTestServer(t)
	defer cleanup()

	req := httptest.NewRequest(http.MethodGet, "/store", nil)
	w := httptest.NewRecorder()

	server.handleStore(w, req)

	resp := w.Result()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected status %d, got %d", http.StatusOK, resp.StatusCode)
	}

	body, _ := io.ReadAll(resp.Body)
	assertHTML(t, string(body), "<title>KV Store")
	if !strings.Contains(string(body), "Key-Value Store") {
		t.Errorf("expected 'Key-Value Store' in body")
	}
}

func TestHTTPServer_handleUserAPI(t *testing.T) {
	server, cleanup := setupTestServer(t)
	defer cleanup()

	req := httptest.NewRequest(http.MethodGet, "/userapi", nil)
	w := httptest.NewRecorder()

	server.handleUserAPI(w, req)

	resp := w.Result()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected status %d, got %d", http.StatusOK, resp.StatusCode)
	}

	body, _ := io.ReadAll(resp.Body)
	assertHTML(t, string(body), "<title>User API")
	if !strings.Contains(string(body), "Read Key") {
		t.Errorf("expected 'Read Key' in body")
	}
}

func TestHTTPServer_handleSystem(t *testing.T) {
	server, cleanup := setupTestServer(t)
	defer cleanup()

	req := httptest.NewRequest(http.MethodGet, "/system", nil)
	w := httptest.NewRecorder()

	server.handleSystem(w, req)

	resp := w.Result()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected status %d, got %d", http.StatusOK, resp.StatusCode)
	}

	body, _ := io.ReadAll(resp.Body)
	assertHTML(t, string(body), "<title>System Introspection")
	if !strings.Contains(string(body), "Go Runtime Statistics") {
		t.Errorf("expected 'Go Runtime Statistics' in body")
	}
}

func TestMaybeJSONToTable_DecodesBase64Value(t *testing.T) {
	inner := `{"nested":"<script>alert(1)</script>"}`
	encoded := base64.StdEncoding.EncodeToString([]byte(inner))
	raw := []byte(`{"key":"/test","value":"` + encoded + `"}`)

	rendered := maybeJSONToTable(raw)
	if !strings.Contains(rendered, "nested") {
		t.Errorf("expected nested JSON key in rendered table, got: %s", rendered)
	}
	if strings.Contains(rendered, "<script>") {
		t.Errorf("expected HTML to be escaped, got: %s", rendered)
	}
}

func TestHTTPServer_UserAPIWriteAndRead(t *testing.T) {
	server, cleanup := setupTestServer(t)
	defer cleanup()

	form := url.Values{
		"key":       {"/demo/key"},
		"old_value": {""},
		"new_value": {"hello"},
	}
	req := httptest.NewRequest(http.MethodPost, "/api/user/write", strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	w := httptest.NewRecorder()
	server.handleUserAPIWrite(w, req)

	if w.Code != http.StatusSeeOther {
		t.Fatalf("expected 303 redirect, got %d", w.Code)
	}
	if loc := w.Header().Get("Location"); loc != "/userapi?success=true" {
		t.Fatalf("expected redirect to /userapi?success=true, got %q", loc)
	}

	readForm := url.Values{"key": {"/demo/key"}, "quorum": {"LOCAL"}}
	readReq := httptest.NewRequest(http.MethodPost, "/api/user/read", strings.NewReader(readForm.Encode()))
	readReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rw := httptest.NewRecorder()
	server.handleUserAPIRead(rw, readReq)

	if rw.Code != http.StatusSeeOther {
		t.Fatalf("expected 303 redirect, got %d", rw.Code)
	}
	if loc := rw.Header().Get("Location"); loc != "/userapi?result=hello" {
		t.Fatalf("expected redirect to /userapi?result=hello, got %q", loc)
	}
}

func TestHTTPServer_CrossOriginRejectedAndBodyBounded(t *testing.T) {
	srv, cleanup := setupTestServer(t)
	defer cleanup()

	form := url.Values{"key": {"/csrf/test"}, "value": {"pwned"}}
	req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8081/api/command", strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Sec-Fetch-Site", "cross-site")
	w := httptest.NewRecorder()
	srv.handleCommand(w, req)
	if w.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for Sec-Fetch-Site cross-site, got %d", w.Code)
	}

	req2 := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8081/api/user/write", strings.NewReader(form.Encode()))
	req2.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req2.Header.Set("Origin", "https://evil.example")
	w2 := httptest.NewRecorder()
	srv.handleUserAPIWrite(w2, req2)
	if w2.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for mismatched Origin, got %d", w2.Code)
	}

	req3 := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8081/api/command", strings.NewReader(form.Encode()))
	req3.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req3.Header.Set("Origin", "null")
	w3 := httptest.NewRecorder()
	srv.handleCommand(w3, req3)
	if w3.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for Origin null, got %d", w3.Code)
	}

	bigBody := "key=/x&value=" + strings.Repeat("a", maxFormBodyBytes+10)
	req4 := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8081/api/command", strings.NewReader(bigBody))
	req4.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	w4 := httptest.NewRecorder()
	srv.handleCommand(w4, req4)
	if w4.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413 for oversized form body, got %d", w4.Code)
	}

	if got := sanitizeURL("javascript:alert(1)"); got != "#" {
		t.Fatalf("expected sanitizeURL(javascript:) = #, got %q", got)
	}
	if got := string(renderHTTPLink("javascript:alert(1)")); strings.Contains(got, "<a ") {
		t.Fatalf("expected renderHTTPLink to omit <a> for invalid URL, got %q", got)
	}
	for i := 0; i < maxOngoingRequests+25; i++ {
		srv.addOngoingRequest("Read", "/k")
	}
	if len(srv.ongoingRequests) != maxOngoingRequests {
		t.Fatalf("expected ongoingRequests capped at %d, got %d", maxOngoingRequests, len(srv.ongoingRequests))
	}

	// Same-origin case-insensitive headers and default-port normalization succeed.
	okReq := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:80/api/command", strings.NewReader(form.Encode()))
	okReq.Host = "127.0.0.1:80"
	okReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	okReq.Header.Set("Sec-Fetch-Site", "Same-Origin")
	okReq.Header.Set("Origin", "http://127.0.0.1")
	okW := httptest.NewRecorder()
	srv.handleCommand(okW, okReq)
	if okW.Code != http.StatusOK {
		t.Fatalf("expected 200 for valid same-origin default-port POST, got %d", okW.Code)
	}

	// Userinfo, path, fragment, and duplicate Origin headers are rejected on shutdown too.
	for _, badOrigin := range []string{"http://user@127.0.0.1:8081", "http://127.0.0.1:8081/x", "http://127.0.0.1:8081#", "https://127.0.0.1:8081"} {
		badReq := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8081/api/user/shutdown", nil)
		badReq.Host = "127.0.0.1:8081"
		badReq.Header.Set("Origin", badOrigin)
		bw := httptest.NewRecorder()
		srv.handleUserAPIShutdown(bw, badReq)
		if bw.Code != http.StatusForbidden {
			t.Fatalf("expected 403 for Origin %q on /api/user/shutdown, got %d", badOrigin, bw.Code)
		}
	}
	dupReq := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8081/api/command", strings.NewReader(form.Encode()))
	dupReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	dupReq.Header.Add("Origin", "http://127.0.0.1:8081")
	dupReq.Header.Add("Origin", "https://evil.example")
	dw := httptest.NewRecorder()
	srv.handleCommand(dw, dupReq)
	if dw.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for duplicate Origin headers, got %d", dw.Code)
	}

	// Monotonic request IDs stay distinct even in tight sequential calls.
	idA := srv.addOngoingRequest("Read", "/a")
	idB := srv.addOngoingRequest("Read", "/b")
	if idA == idB {
		t.Fatalf("expected distinct ongoing request IDs, both %q", idA)
	}
}

func TestHTTPServer_HandleUserAPIPrefixResultStrictJSONAndLargePayload(t *testing.T) {
	srv, cleanup := setupTestServer(t)
	defer cleanup()

	// Valid payload exceeding 64 KiB must decode and render table cells (no raw fallback).
	bigVal := strings.Repeat("v", 70<<10)
	bigJSON := `[{"key":"/k/large","value":"` + bigVal + `"}]`
	req := httptest.NewRequest(http.MethodGet, "/userapi?prefix_result="+url.QueryEscape(bigJSON), nil)
	w := httptest.NewRecorder()
	srv.handleUserAPI(w, req)
	body := w.Body.String()
	if w.Code != http.StatusOK || !strings.Contains(body, "/k/large") || !strings.Contains(body, bigVal) || strings.Contains(body, `[{&quot;key&quot;`) {
		t.Fatalf("expected >64 KiB prefix_result JSON rendered as table, code=%d len=%d", w.Code, len(body))
	}

	// Unknown field or trailing JSON triggers strict decode fallback (HTML-escaped).
	for _, bad := range []string{
		`[{"key":"/k","value":"v","extra":true}]`,
		`[{"key":"/k","value":"v"}]{}`,
	} {
		r := httptest.NewRequest(http.MethodGet, "/userapi?prefix_result="+url.QueryEscape(bad), nil)
		rec := httptest.NewRecorder()
		srv.handleUserAPI(rec, r)
		if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), html.EscapeString(bad)) {
			t.Fatalf("expected strict fallback for %q, code=%d", bad, rec.Code)
		}
	}
}

func TestHTTPServer_HandleCommandRejectsLockRecordKey(t *testing.T) {
	srv, cleanup := setupTestServer(t)
	defer cleanup()

	form := url.Values{}
	form.Set("key", "/res/_lockable")
	form.Set("value", "tamper")
	req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8081/api/command", strings.NewReader(form.Encode()))
	req.Host = "127.0.0.1:8081"
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	w := httptest.NewRecorder()
	srv.handleCommand(w, req)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 Bad Request for _lockable command, got %d", w.Code)
	}
}

func TestNewHTTPServer_InstallsDefaultLockCheckerWithoutOverriding(t *testing.T) {
	store, err := state.NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	defer store.Close()
	acceptor := paxos.NewAcceptor("http-1", nil, store)
	cell := paxos.NewCell("http-1", store, nil, acceptor, nil, "127.0.0.1:50001", "http://127.0.0.1:8081")
	_ = NewHTTPServer(":8081", store, cell)

	lockRaw := fmt.Sprintf(`{"agent_id":"holder-1","expires_at":%d}`, time.Now().Add(time.Minute).UnixNano())
	if err := store.CommitKV("/hdef/_lockable", []byte(lockRaw), "data", 1); err != nil {
		t.Fatalf("CommitKV: %v", err)
	}
	if pResp, err := acceptor.Prepare(context.Background(), &paxosv1.PrepareRequest{
		AgentId: "other-2", Key: "/hdef/_lockable@2",
		ProposalId: &paxosv1.ProposalID{Number: 1, AgentId: "other-2"},
	}); err != nil || !pResp.GetPromised() {
		t.Fatalf("Prepare failed: resp=%+v err=%v", pResp, err)
	}
	accResp, err := acceptor.Accept(context.Background(), &paxosv1.AcceptRequest{
		AgentId: "other-2", Key: "/hdef/_lockable@2",
		ProposalId: &paxosv1.ProposalID{Number: 1, AgentId: "other-2"},
		Value:      []byte("\x00synod-slot-v1:\x01v2:fresh\x01other-2\x01op-1\x00"),
	})
	if err != nil || accResp.GetAccepted() {
		t.Fatalf("expected NewHTTPServer default checker to fence _lockable Accept, got (%+v, %v)", accResp, err)
	}

	store2, err := state.NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore2: %v", err)
	}
	defer store2.Close()
	acc2 := paxos.NewAcceptor("http-2", nil, store2)
	cell2 := paxos.NewCell("http-2", store2, nil, acc2, nil, "127.0.0.1:50002", "http://127.0.0.1:8082")
	customCalled := false
	cell2.SetLockChecker(func(ctx context.Context, key string) error {
		customCalled = true
		return errors.New("http-custom-policy")
	})
	_ = NewHTTPServer(":8082", store2, cell2)
	if err := cell2.Propose(context.Background(), "/x", []byte("v"), paxos.QuorumMajority); err == nil || !customCalled || !strings.Contains(err.Error(), "http-custom-policy") {
		t.Fatalf("expected custom lock checker preserved, called=%v err=%v", customCalled, err)
	}
}
