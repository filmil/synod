// SPDX-License-Identifier: Apache-2.0

package server

import (
	"context"
	"embed"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"html/template"
	"net"
	"net/http"
	"net/url"
	"runtime"
	"runtime/pprof"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/bazelbuild/rules_go/go/runfiles"
	"github.com/filmil/synod/internal/constants"
	"github.com/filmil/synod/internal/identity"
	"github.com/filmil/synod/internal/paxos"
	"github.com/filmil/synod/internal/state"
	"github.com/filmil/synod/internal/userapi"
	"github.com/filmil/synod/internal/validate"
	paxosv1 "github.com/filmil/synod/proto/paxos/v1"
	"github.com/golang/glog"
)

// OngoingRequest tracks the state of a User API request initiated via the web dashboard.
type OngoingRequest struct {
	// ID is a unique identifier for the request.
	ID string
	// Type indicates the kind of request (e.g., Read, CompareAndWrite).
	Type string
	// Key is the target key path for the request.
	Key string
	// StartTime records when the request was initiated.
	StartTime time.Time
	// Result contains the outcome message or value as a string.
	Result string
	// Finished indicates whether the request has completed.
	Finished bool
	// Success indicates if a finished request was successful.
	Success bool
}

//go:embed templates/*.html
var templateFS embed.FS

var pageTemplates = func() map[string]*template.Template {
	pages := []string{
		"command.html",
		"grpc.html",
		"index.html",
		"messages.html",
		"peers.html",
		"store.html",
		"system.html",
		"userapi.html",
	}
	m := make(map[string]*template.Template, len(pages))
	for _, p := range pages {
		m[p] = template.Must(template.ParseFS(templateFS, "templates/layout.html", "templates/"+p))
	}
	return m
}()

var (
	jsonMapTemplate         = template.Must(template.New("jsonMap").Parse(jsonMapTmpl))
	jsonArrayTemplate       = template.Must(template.New("jsonArray").Parse(jsonArrayTmpl))
	wrappedValueTemplate    = template.Must(template.New("wrapped").Parse(wrappedValueTmpl))
	ongoingRequestsTemplate = template.Must(template.New("ongoing").Parse(ongoingRequestsTmpl))
	prefixResultsTemplate   = template.Must(template.New("prefixRes").Parse(prefixResultsTmpl))
	fallbackPlainTemplate   = template.Must(template.New("plain").Parse(fallbackPlainTmpl))
)

// HTTPServer provides a web dashboard for inspecting agent state and issuing commands.
type BaseData struct {
	Title     string
	AgentName string
	ActiveNav string
}

type Participant struct {
	IDLabel   template.HTML
	ShortName string
	GRPCAddr  string
	HTTPLink  template.HTML
}

type IndexData struct {
	BaseData
	AgentID      template.HTML
	AgentCert    string
	KeysCount    int
	Participants []Participant
}

type Peer struct {
	Label     template.HTML
	AgentID   string
	Endpoints template.HTML
}

type Message struct {
	ID        int64
	Timestamp string
	Type      string
	Sender    string
	Receiver  string
	Request   template.HTML
	Reply     template.HTML
}

type MessagesData struct {
	BaseData
	Peers    []Peer
	Messages []Message
}

type KnownPeer struct {
	ID       string
	Name     string
	GRPCAddr string
	HTTPLink template.HTML
	HasCert  bool
	CertPEM  string
}

type PeersData struct {
	BaseData
	Peers []KnownPeer
}

type KV struct {
	Key     template.HTML
	Value   template.HTML
	Type    string
	Version uint64
}

type StoreData struct {
	BaseData
	KVs []KV
}

type CommandData struct {
	BaseData
	Key   string
	Value string
}

type UserAPIData struct {
	BaseData
	StatusMsg   template.HTML
	OngoingHTML template.HTML
}

type SystemData struct {
	BaseData
	NumCPU        int
	NumGoroutines int
	Alloc         uint64
	AllocMB       float64
	TotalAlloc    uint64
	TotalAllocMB  float64
	Sys           uint64
	SysMB         float64
	NumGC         uint32
	ShowDump      bool
	Dump          string
}

type GRPCServerData struct {
	ServerID       int64
	CallsStarted   int64
	CallsSucceeded int64
	CallsFailed    int64
	LastCall       string
}

type GRPCChannelData struct {
	ChannelID      int64
	Target         string
	State          string
	CallsStarted   int64
	CallsSucceeded int64
	CallsFailed    int64
}

type GRPCAlert struct {
	Type    string
	Message string
}

type GRPCStatusData struct {
	BaseData
	Alerts   []GRPCAlert
	Servers  []GRPCServerData
	Channels []GRPCChannelData
}

const (
	jsonMapTmpl = `
<table class="table table-sm table-bordered mb-0" style="font-size: 0.85em; width: auto; max-width: 100%;">
  <tbody>
    {{range .}}
    <tr>
      <th class="table-light align-top" style="width: 1%; white-space: nowrap;">{{.Key}}</th>
      <td>{{.Value}}</td>
    </tr>
    {{end}}
  </tbody>
</table>`

	jsonArrayTmpl = `
<table class="table table-sm table-bordered mb-0" style="font-size: 0.85em; width: auto; max-width: 100%;">
  <tbody>
    {{range .}}
    <tr>
      <th class="table-light align-top" style="width: 1%; white-space: nowrap;">[{{.Index}}]</th>
      <td>{{.Value}}</td>
    </tr>
    {{end}}
  </tbody>
</table>`

	wrappedValueTmpl = `<div style="white-space: pre-wrap; font-family: monospace; word-break: break-all;">{{.}}</div>`

	ongoingRequestsTmpl = `
<div class="card shadow-sm mb-4">
  <div class="card-header bg-dark text-white">Recently Executed / Ongoing Requests</div>
  <div class="card-body">
    <div class="table-responsive">
      <table class="table table-sm table-hover">
        <thead><tr><th>Time</th><th>Type</th><th>Key</th><th>Status</th><th>Result</th></tr></thead>
        <tbody>
          {{range .}}
          <tr>
            <td>{{.Time}}</td>
            <td>{{.Type}}</td>
            <td><code>{{.Key}}</code></td>
            <td>{{.StatusHTML}}</td>
            <td><small>{{.Result}}</small></td>
          </tr>
          {{end}}
        </tbody>
      </table>
    </div>
  </div>
</div>`

	prefixResultsTmpl = `
<div class="table-responsive">
  <table class="table table-sm table-bordered bg-white mt-2 mb-0" style="font-size: 0.85em;">
    <thead><tr><th>Key</th><th>Value</th></tr></thead>
    <tbody>
      {{range .}}
      <tr><td><code>{{.Key}}</code></td><td>{{.Value}}</td></tr>
      {{end}}
    </tbody>
  </table>
</div>`

	fallbackPlainTmpl = `<pre class="small mb-0" style="max-height: 100px; overflow: auto;"><code>{{.}}</code></pre>`
)

// HTTPServer provides a web dashboard for inspecting agent state and issuing commands.
type HTTPServer struct {
	store   *state.Store
	cell    *paxos.Cell
	userAPI *userapi.UserAPI
	addr    string

	mu              sync.Mutex
	nextReqID       uint64
	ongoingRequests []OngoingRequest
}

// NewHTTPServer initializes a new HTTPServer.
func NewHTTPServer(addr string, store *state.Store, cell *paxos.Cell) *HTTPServer {
	uAPI := userapi.New(cell)
	if cell != nil {
		cell.SetDefaultLockChecker(uAPI.CheckLocks)
	}
	return &HTTPServer{
		addr:            addr,
		store:           store,
		cell:            cell,
		userAPI:         uAPI,
		ongoingRequests: []OngoingRequest{},
	}
}

const (
	maxOngoingRequests = 100
	maxFormBodyBytes   = 1 << 20
)

func (s *HTTPServer) addOngoingRequest(reqType, key string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.nextReqID++
	id := fmt.Sprintf("req-%d", s.nextReqID)
	s.ongoingRequests = append([]OngoingRequest{{
		ID:        id,
		Type:      reqType,
		Key:       key,
		StartTime: time.Now(),
	}}, s.ongoingRequests...) // Prepend
	if len(s.ongoingRequests) > maxOngoingRequests {
		s.ongoingRequests = s.ongoingRequests[:maxOngoingRequests]
	}
	return id
}

func (s *HTTPServer) completeOngoingRequest(id string, success bool, result string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, r := range s.ongoingRequests {
		if r.ID == id {
			s.ongoingRequests[i].Finished = true
			s.ongoingRequests[i].Success = success
			s.ongoingRequests[i].Result = result
			return
		}
	}
}

func withSecurityHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Security-Policy", "default-src 'self'; style-src 'self' 'unsafe-inline'; script-src 'self' 'unsafe-inline'")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("X-Frame-Options", "DENY")
		w.Header().Set("Strict-Transport-Security", "max-age=63072000; includeSubDomains")
		w.Header().Set("Referrer-Policy", "strict-origin-when-cross-origin")
		next.ServeHTTP(w, r)
	})
}

// Run starts the HTTP server on the provided listener.
func (s *HTTPServer) Run(lis net.Listener) error {
	mux := http.NewServeMux()
	mux.HandleFunc("/", s.handleIndex)
	mux.HandleFunc("/messages", s.handleMessages)
	mux.HandleFunc("/peers", s.handlePeers)
	mux.HandleFunc("/store", s.handleStore)
	mux.HandleFunc("/system", s.handleSystem)
	mux.HandleFunc("/grpc", s.handleGRPC)
	mux.HandleFunc("/api/command", s.handleCommand)
	mux.HandleFunc("/userapi", s.handleUserAPI)
	mux.HandleFunc("/api/user/read", s.handleUserAPIRead)
	mux.HandleFunc("/api/user/readprefix", s.handleUserAPIReadPrefix)
	mux.HandleFunc("/api/user/write", s.handleUserAPIWrite)
	mux.HandleFunc("/api/user/lock/acquire", s.handleUserAPILockAcquire)
	mux.HandleFunc("/api/user/lock/release", s.handleUserAPILockRelease)
	mux.HandleFunc("/api/user/lock/renew", s.handleUserAPILockRenew)
	mux.HandleFunc("/api/user/shutdown", s.handleUserAPIShutdown)

	// Serve locally saved bootstrap via runfiles
	mux.HandleFunc("/static/bootstrap.min.css", func(w http.ResponseWriter, r *http.Request) {
		path, err := runfiles.Rlocation("_main/third_party/bootstrap/bootstrap.min.css")
		if err != nil {
			path, err = runfiles.Rlocation("synod/third_party/bootstrap/bootstrap.min.css")
		}
		if err != nil {
			glog.Errorf("Failed to resolve runfile: %v", err)
			http.Error(w, "File not found", http.StatusNotFound)
			return
		}
		http.ServeFile(w, r, path)
	})
	mux.HandleFunc("/static/bootstrap.bundle.min.js", func(w http.ResponseWriter, r *http.Request) {
		path, err := runfiles.Rlocation("_main/third_party/bootstrap/bootstrap.bundle.min.js")
		if err != nil {
			path, err = runfiles.Rlocation("synod/third_party/bootstrap/bootstrap.bundle.min.js")
		}
		if err != nil {
			glog.Errorf("Failed to resolve runfile: %v", err)
			http.Error(w, "File not found", http.StatusNotFound)
			return
		}
		http.ServeFile(w, r, path)
	})

	httpSrv := &http.Server{
		Handler:           withSecurityHeaders(mux),
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      130 * time.Second,
		IdleTimeout:       120 * time.Second,
	}
	return httpSrv.Serve(lis)
}

func (s *HTTPServer) getConsensusMembers() (map[string]state.PeerInfo, error) {
	val, _, _, _, err := s.store.GetKVEntry(constants.PeersKey)
	if err != nil {
		return nil, fmt.Errorf("failed to get peers from KV store: %w", err)
	}
	members := make(map[string]state.PeerInfo)
	if len(val) > 0 {
		parsed, err := state.ParsePeersMap(val)
		if err != nil {
			glog.Errorf("Failed to parse peers map: %v", err)
			return nil, fmt.Errorf("failed to parse peers map: %w", err)
		}
		members = parsed
	}
	return members, nil
}

func (s *HTTPServer) renderPage(w http.ResponseWriter, page string, data any) {
	tmpl, ok := pageTemplates[page]
	if !ok {
		glog.Errorf("Unknown template %q", page)
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/html")
	if err := tmpl.ExecuteTemplate(w, "layout.html", data); err != nil {
		glog.Errorf("Template execution failed for %s: %v", page, err)
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
	}
}

func (s *HTTPServer) prepareBaseData(title, activeNav string) (BaseData, error) {
	shortName, err := s.store.GetShortName()
	if err != nil {
		return BaseData{}, err
	}
	return BaseData{
		Title:     title,
		AgentName: shortName,
		ActiveNav: activeNav,
	}, nil
}

func renderHTTPLink(rawURL string) template.HTML {
	if rawURL == "" {
		return `<span class="text-muted">N/A</span>`
	}
	canon, err := validate.ValidateHTTPURL(rawURL)
	if err != nil {
		return `<span class="text-muted">Invalid URL</span>`
	}
	return template.HTML(fmt.Sprintf(`<a href="%s" class="text-decoration-none" target="_blank" rel="noopener noreferrer">%s</a>`,
		html.EscapeString(canon), html.EscapeString(canon)))
}

func normalizeOriginHost(scheme, hostport string) string {
	lower := strings.ToLower(hostport)
	host, port, err := net.SplitHostPort(lower)
	if err != nil {
		return lower
	}
	if (scheme == "http" && port == "80") || (scheme == "https" && port == "443") {
		if strings.Contains(host, ":") {
			return "[" + host + "]"
		}
		return host
	}
	return lower
}

func rejectCrossOriginPost(w http.ResponseWriter, r *http.Request) bool {
	if sites := r.Header.Values("Sec-Fetch-Site"); len(sites) > 0 {
		if len(sites) > 1 {
			http.Error(w, "Cross-origin request rejected", http.StatusForbidden)
			return true
		}
		if !strings.EqualFold(sites[0], "same-origin") && !strings.EqualFold(sites[0], "none") {
			http.Error(w, "Cross-origin request rejected", http.StatusForbidden)
			return true
		}
	}
	if origins := r.Header.Values("Origin"); len(origins) > 0 {
		if len(origins) > 1 || r.Host == "" {
			http.Error(w, "Cross-origin request rejected", http.StatusForbidden)
			return true
		}
		rawOrigin := origins[0]
		if strings.ContainsAny(rawOrigin, "?#") {
			http.Error(w, "Cross-origin request rejected", http.StatusForbidden)
			return true
		}
		u, err := url.Parse(rawOrigin)
		expectedScheme := "http"
		if r.TLS != nil {
			expectedScheme = "https"
		}
		if err != nil || u.Scheme != expectedScheme || u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" ||
			normalizeOriginHost(u.Scheme, u.Host) != normalizeOriginHost(expectedScheme, r.Host) {
			http.Error(w, "Cross-origin request rejected", http.StatusForbidden)
			return true
		}
	}
	return false
}

func parseBoundedForm(w http.ResponseWriter, r *http.Request) bool {
	r.Body = http.MaxBytesReader(w, r.Body, maxFormBodyBytes)
	if err := r.ParseForm(); err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			http.Error(w, "Request body too large", http.StatusRequestEntityTooLarge)
		} else {
			http.Error(w, "Invalid form body", http.StatusBadRequest)
		}
		return false
	}
	return true
}

func (s *HTTPServer) prepareParticipants(members map[string]state.PeerInfo, selfID string) []Participant {
	var ids []string
	for id := range members {
		ids = append(ids, id)
	}
	sort.Strings(ids)

	var participants []Participant
	for _, id := range ids {
		idWrapped := string(renderWrapped(id, 40))
		label := idWrapped
		if id == selfID {
			label = fmt.Sprintf(`%s <span class="badge bg-secondary">self</span>`, idWrapped)
		}
		info := members[id]

		grpcAddr := info.GRPCAddr
		if grpcAddr == "" {
			grpcAddr = "unknown"
		}
		participants = append(participants, Participant{
			IDLabel:   template.HTML(label),
			ShortName: info.ShortName,
			GRPCAddr:  grpcAddr,
			HTTPLink:  renderHTTPLink(info.HTTPURL),
		})
	}
	return participants
}

func (s *HTTPServer) handleIndex(w http.ResponseWriter, r *http.Request) {
	agentID, err := s.store.GetAgentID()
	if err != nil {
		http.Error(w, "Failed to get Agent ID", http.StatusInternalServerError)
		return
	}

	base, err := s.prepareBaseData("Status", "status")
	if err != nil {
		http.Error(w, "Failed to prepare base data", http.StatusInternalServerError)
		return
	}

	members, err := s.getConsensusMembers()
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	kvs, err := s.store.GetAllKVs()
	if err != nil {
		http.Error(w, "Failed to get KV store", http.StatusInternalServerError)
		return
	}

	data := IndexData{
		BaseData:     base,
		AgentID:      renderWrapped(agentID, 40),
		KeysCount:    len(kvs),
		Participants: s.prepareParticipants(members, agentID),
	}

	if ident, err := s.store.GetIdentity(""); err == nil {
		data.AgentCert = string(identity.MarshalCertificate(ident.Certificate))
	}

	s.renderPage(w, "index.html", data)
}

func (s *HTTPServer) handleMessages(w http.ResponseWriter, r *http.Request) {
	agentID, err := s.store.GetAgentID()
	if err != nil {
		http.Error(w, "Failed to get Agent ID", http.StatusInternalServerError)
		return
	}

	base, err := s.prepareBaseData("Messages", "messages")
	if err != nil {
		http.Error(w, "Failed to prepare base data", http.StatusInternalServerError)
		return
	}

	entries, err := s.store.GetRecentMessages(100)
	if err != nil {
		http.Error(w, "Failed to get recent messages", http.StatusInternalServerError)
		return
	}

	members, err := s.getConsensusMembers()
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	data := MessagesData{
		BaseData: base,
	}

	var ids []string
	for id := range members {
		ids = append(ids, id)
	}
	sort.Strings(ids)

	for _, id := range ids {
		info := members[id]
		label := html.EscapeString(info.ShortName)
		if id == agentID {
			label = fmt.Sprintf("%s <span class=\"badge bg-secondary\">self</span>", label)
		}

		grpcAddr := info.GRPCAddr
		if grpcAddr == "" {
			grpcAddr = "unknown"
		}
		endpoints := fmt.Sprintf("<code>%s</code>", html.EscapeString(grpcAddr))
		if info.HTTPURL != "" {
			endpoints += " | " + string(renderHTTPLink(info.HTTPURL))
		}

		data.Peers = append(data.Peers, Peer{
			Label:     template.HTML(label),
			AgentID:   id,
			Endpoints: template.HTML(endpoints),
		})
	}

	for _, e := range entries {
		senderName := e.Sender
		if info, ok := members[e.Sender]; ok {
			senderName = info.ShortName
		}
		receiverName := e.Receiver
		if info, ok := members[e.Receiver]; ok {
			receiverName = info.ShortName
		}

		data.Messages = append(data.Messages, Message{
			ID:        e.ID,
			Timestamp: e.Timestamp,
			Type:      e.Type,
			Sender:    senderName,
			Receiver:  receiverName,
			Request:   template.HTML(maybeJSONToTable([]byte(e.Message))),
			Reply:     template.HTML(maybeJSONToTable([]byte(e.Reply))),
		})
	}

	s.renderPage(w, "messages.html", data)
}

func (s *HTTPServer) handlePeers(w http.ResponseWriter, r *http.Request) {
	agentID, err := s.store.GetAgentID()
	if err != nil {
		http.Error(w, "Failed to get Agent ID", http.StatusInternalServerError)
		return
	}

	base, err := s.prepareBaseData("Peers", "peers")
	if err != nil {
		http.Error(w, "Failed to prepare base data", http.StatusInternalServerError)
		return
	}

	members, err := s.getConsensusMembers()
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	data := PeersData{
		BaseData: base,
	}

	var ids []string
	for id := range members {
		if id != agentID { // Tabulate all *other* known peers
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)

	for _, id := range ids {
		info := members[id]

		grpcAddr := info.GRPCAddr
		if grpcAddr == "" {
			grpcAddr = "unknown"
		}

		certPEM := ""
		if len(info.Certificate) > 0 {
			if cert, err := identity.UnmarshalCertificate(info.Certificate); err == nil {
				certPEM = string(identity.MarshalCertificate(cert))
			}
		}

		data.Peers = append(data.Peers, KnownPeer{
			ID:       id,
			Name:     info.ShortName,
			GRPCAddr: grpcAddr,
			HTTPLink: renderHTTPLink(info.HTTPURL),
			HasCert:  len(info.Certificate) > 0,
			CertPEM:  certPEM,
		})
	}

	s.renderPage(w, "peers.html", data)
}

func (s *HTTPServer) handleStore(w http.ResponseWriter, r *http.Request) {
	base, err := s.prepareBaseData("KV Store", "store")
	if err != nil {
		http.Error(w, "Failed to prepare base data", http.StatusInternalServerError)
		return
	}

	kvs, err := s.store.GetAllKVs()
	if err != nil {
		http.Error(w, "Failed to get KV store", http.StatusInternalServerError)
		return
	}

	data := StoreData{
		BaseData: base,
	}

	for _, kv := range kvs {
		data.KVs = append(data.KVs, KV{
			Key:     renderWrapped(kv.Key, 40),
			Value:   template.HTML(maybeJSONToTable(kv.Value)),
			Type:    kv.Type,
			Version: kv.Version,
		})
	}

	s.renderPage(w, "store.html", data)
}

func (s *HTTPServer) handleCommand(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if rejectCrossOriginPost(w, r) || !parseBoundedForm(w, r) {
		return
	}

	key := r.FormValue("key")
	if key == "" {
		http.Error(w, "Key is required", http.StatusBadRequest)
		return
	}
	if validate.IsLockRecordKey(key) {
		http.Error(w, fmt.Sprintf("Lock key %s must use AcquireLock, RenewLock, or ReleaseLock", key), http.StatusBadRequest)
		return
	}

	val := r.FormValue("value")
	if val == "" {
		http.Error(w, "Value is required", http.StatusBadRequest)
		return
	}

	glog.Infof("HTTP: Received proposal for key %s with value: %s", key, val)

	// Wrap in timeout
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Minute)
	defer cancel()

	if err := s.cell.Propose(ctx, key, []byte(val), paxos.QuorumMajority); err != nil {
		glog.Errorf("HTTP: Proposal failed: %v", err)
		http.Error(w, fmt.Sprintf("Paxos proposal failed: %v", err), http.StatusInternalServerError)
		return
	}

	base, err := s.prepareBaseData("Proposal Success", "")
	if err != nil {
		http.Error(w, "Failed to prepare base data", http.StatusInternalServerError)
		return
	}

	data := CommandData{
		BaseData: base,
		Key:      key,
		Value:    val,
	}

	s.renderPage(w, "command.html", data)
}

func (s *HTTPServer) handleUserAPI(w http.ResponseWriter, r *http.Request) {
	base, err := s.prepareBaseData("User API", "userapi")
	if err != nil {
		http.Error(w, "Failed to prepare base data", http.StatusInternalServerError)
		return
	}

	s.mu.Lock()
	ongoing := make([]OngoingRequest, len(s.ongoingRequests))
	copy(ongoing, s.ongoingRequests)
	s.mu.Unlock()

	data := UserAPIData{
		BaseData: base,
	}

	ongoingHTML := ""
	if len(ongoing) > 0 {
		type renderEntry struct {
			Time       string
			Type       string
			Key        string
			StatusHTML template.HTML
			Result     string
		}
		var entries []renderEntry
		for _, r := range ongoing {
			status := "<span class=\"badge bg-secondary\">Ongoing...</span>"
			if r.Finished {
				if r.Success {
					status = "<span class=\"badge bg-success\">Success</span>"
				} else {
					status = "<span class=\"badge bg-danger\">Failed</span>"
				}
			}
			resultText := r.Result
			if len(resultText) > 100 {
				resultText = resultText[:97] + "..."
			}
			entries = append(entries, renderEntry{
				Time:       r.StartTime.Format("15:04:05"),
				Type:       r.Type,
				Key:        r.Key,
				StatusHTML: template.HTML(status),
				Result:     resultText,
			})
		}
		var sb strings.Builder
		ongoingRequestsTemplate.Execute(&sb, entries)
		ongoingHTML = sb.String()
	}
	data.OngoingHTML = template.HTML(ongoingHTML)

	// Check for result flash message
	statusMsg := ""
	if r.URL.Query().Get("success") == "true" {
		statusMsg = `<div class="alert alert-success mb-4" role="alert">Operation completed successfully.</div>`
	} else if errMsg := r.URL.Query().Get("error"); errMsg != "" {
		statusMsg = fmt.Sprintf(`<div class="alert alert-danger mb-4" role="alert">Operation failed: %s</div>`, html.EscapeString(errMsg))
	} else if resultMsg := r.URL.Query().Get("result"); resultMsg != "" {
		statusMsg = fmt.Sprintf(`<div class="alert alert-info mb-4" role="alert">Read Result: <code>%s</code></div>`, html.EscapeString(resultMsg))
	} else if prefixResult := r.URL.Query().Get("prefix_result"); prefixResult != "" {
		// PrefixResEntry is used to unmarshal the prefix read results.
		// We use string instead of template.HTML for Value to ensure that
		// html/template automatically escapes any malicious content.
		type PrefixResEntry struct {
			Key   string `json:"key"`
			Value string `json:"value"`
		}
		var resEntries []PrefixResEntry
		maxBytes := len(prefixResult)
		if maxBytes == 0 {
			maxBytes = 1
		}
		if err := validate.DecodeJSONStrict([]byte(prefixResult), maxBytes, &resEntries); err != nil {
			// Fallback if not valid JSON (e.g. error message)
			statusMsg = fmt.Sprintf(`<div class="alert alert-info mb-4" role="alert"><h6 class="alert-heading">Prefix Read Result:</h6>%s</div>`, html.EscapeString(prefixResult))
		} else {
			var sb strings.Builder
			prefixResultsTemplate.Execute(&sb, resEntries)
			statusMsg = fmt.Sprintf(`<div class="alert alert-info mb-4" role="alert"><h6 class="alert-heading">Prefix Read Result:</h6>%s</div>`, sb.String())
		}
	}
	data.StatusMsg = template.HTML(statusMsg)

	s.renderPage(w, "userapi.html", data)
}

// runUserAPIOp wraps the common POST validation, ongoing request tracking,
// timeout context, and redirect handling for User API dashboard endpoints.
func (s *HTTPServer) runUserAPIOp(
	w http.ResponseWriter,
	r *http.Request,
	opName, key string,
	fn func(ctx context.Context) (param, paramVal, summary string, err error),
) {
	reqID := s.addOngoingRequest(opName, key)
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Minute)
	defer cancel()

	param, paramVal, summary, err := fn(ctx)
	if err != nil {
		s.completeOngoingRequest(reqID, false, err.Error())
		http.Redirect(w, r, "/userapi?error="+url.QueryEscape(err.Error()), http.StatusSeeOther)
		return
	}
	s.completeOngoingRequest(reqID, true, summary)
	if param == "" {
		http.Redirect(w, r, "/userapi?success=true", http.StatusSeeOther)
		return
	}
	http.Redirect(w, r, "/userapi?"+param+"="+url.QueryEscape(paramVal), http.StatusSeeOther)
}

func (s *HTTPServer) handleUserAPIRead(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Redirect(w, r, "/userapi", http.StatusSeeOther)
		return
	}
	if rejectCrossOriginPost(w, r) || !parseBoundedForm(w, r) {
		return
	}
	key := r.FormValue("key")
	qStr := r.FormValue("quorum")
	quorum := paxosv1.ReadQuorum_READ_QUORUM_UNSPECIFIED
	switch qStr {
	case "LOCAL":
		quorum = paxosv1.ReadQuorum_READ_QUORUM_LOCAL
	case "MAJORITY":
		quorum = paxosv1.ReadQuorum_READ_QUORUM_MAJORITY
	case "ALL":
		quorum = paxosv1.ReadQuorum_READ_QUORUM_ALL
	}

	s.runUserAPIOp(w, r, "Read ("+qStr+")", key, func(ctx context.Context) (string, string, string, error) {
		resp, err := s.userAPI.Read(ctx, key, quorum)
		if err != nil {
			return "", "", "", err
		}
		if resp == nil || resp.Value == nil {
			return "", "", "", fmt.Errorf("key not found")
		}
		resStr := string(resp.Value)
		return "result", resStr, resStr, nil
	})
}

func (s *HTTPServer) handleUserAPIReadPrefix(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Redirect(w, r, "/userapi", http.StatusSeeOther)
		return
	}
	if rejectCrossOriginPost(w, r) || !parseBoundedForm(w, r) {
		return
	}
	prefix := r.FormValue("prefix")

	s.runUserAPIOp(w, r, "ReadPrefix", prefix, func(ctx context.Context) (string, string, string, error) {
		resp, err := s.userAPI.ReadPrefix(ctx, prefix)
		if err != nil {
			return "", "", "", err
		}
		if len(resp.Entries) == 0 {
			return "prefix_result", "No keys found with this prefix.", "no keys found", nil
		}
		type PrefixResEntry struct {
			Key   string `json:"key"`
			Value string `json:"value"`
		}
		resEntries := make([]PrefixResEntry, 0, len(resp.Entries))
		for _, e := range resp.Entries {
			resEntries = append(resEntries, PrefixResEntry{Key: e.Key, Value: string(e.Value)})
		}
		jsonBytes, err := json.Marshal(resEntries)
		if err != nil {
			return "", "", "", fmt.Errorf("failed to encode result")
		}
		return "prefix_result", string(jsonBytes), fmt.Sprintf("found %d entries", len(resp.Entries)), nil
	})
}

func (s *HTTPServer) handleUserAPIWrite(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Redirect(w, r, "/userapi", http.StatusSeeOther)
		return
	}
	if rejectCrossOriginPost(w, r) || !parseBoundedForm(w, r) {
		return
	}
	key := r.FormValue("key")
	oldVal := r.FormValue("old_value")
	newVal := r.FormValue("new_value")

	s.runUserAPIOp(w, r, "CompareAndWrite", key, func(ctx context.Context) (string, string, string, error) {
		resp, err := s.userAPI.CompareAndWrite(ctx, key, []byte(oldVal), []byte(newVal), paxos.QuorumMajority)
		if err != nil {
			return "", "", "", err
		}
		if !resp.Success {
			return "", "", "", fmt.Errorf("%s", resp.Message)
		}
		return "", "", "Success (Version " + strconv.FormatUint(resp.Version, 10) + ")", nil
	})
}

func (s *HTTPServer) handleUserAPILockAcquire(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Redirect(w, r, "/userapi", http.StatusSeeOther)
		return
	}
	if rejectCrossOriginPost(w, r) || !parseBoundedForm(w, r) {
		return
	}
	keyPath := r.FormValue("key_path")
	dur, err := strconv.ParseInt(r.FormValue("duration"), 10, 64)
	if err != nil {
		http.Redirect(w, r, "/userapi?error="+url.QueryEscape("invalid duration format"), http.StatusSeeOther)
		return
	}

	s.runUserAPIOp(w, r, "AcquireLock", keyPath, func(ctx context.Context) (string, string, string, error) {
		resp, err := s.userAPI.AcquireLock(ctx, &paxosv1.AcquireLockRequest{KeyPath: keyPath, DurationMs: dur})
		if err != nil {
			return "", "", "", err
		}
		if !resp.Success {
			return "", "", "", fmt.Errorf("%s", resp.Message)
		}
		return "", "", "Lock Acquired", nil
	})
}

func (s *HTTPServer) handleUserAPILockRelease(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Redirect(w, r, "/userapi", http.StatusSeeOther)
		return
	}
	if rejectCrossOriginPost(w, r) || !parseBoundedForm(w, r) {
		return
	}
	keyPath := r.FormValue("key_path")

	s.runUserAPIOp(w, r, "ReleaseLock", keyPath, func(ctx context.Context) (string, string, string, error) {
		resp, err := s.userAPI.ReleaseLock(ctx, &paxosv1.ReleaseLockRequest{KeyPath: keyPath})
		if err != nil {
			return "", "", "", err
		}
		if !resp.Success {
			return "", "", "", fmt.Errorf("%s", resp.Message)
		}
		return "", "", "Lock Released", nil
	})
}

func (s *HTTPServer) handleUserAPILockRenew(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Redirect(w, r, "/userapi", http.StatusSeeOther)
		return
	}
	if rejectCrossOriginPost(w, r) || !parseBoundedForm(w, r) {
		return
	}
	keyPath := r.FormValue("key_path")
	dur, err := strconv.ParseInt(r.FormValue("duration"), 10, 64)
	if err != nil {
		http.Redirect(w, r, "/userapi?error="+url.QueryEscape("invalid duration format"), http.StatusSeeOther)
		return
	}

	s.runUserAPIOp(w, r, "RenewLock", keyPath, func(ctx context.Context) (string, string, string, error) {
		resp, err := s.userAPI.RenewLock(ctx, &paxosv1.RenewLockRequest{KeyPath: keyPath, DurationMs: dur})
		if err != nil {
			return "", "", "", err
		}
		if !resp.Success {
			return "", "", "", fmt.Errorf("%s", resp.Message)
		}
		return "", "", "Lock Renewed", nil
	})
}

// maybeJSONToTable attempts to parse a string/byte slice as JSON.
// If it's a valid JSON object or array, it renders it as a nested HTML table.
// Otherwise, it returns the content wrapped in standard <pre><code> blocks.

func sanitizeURL(rawURL string) string {
	canon, err := validate.ValidateHTTPURL(rawURL)
	if err != nil {
		return "#"
	}
	return canon
}

func maybeJSONToTable(data []byte) string {
	if len(data) == 0 {
		return ""
	}

	var obj interface{}
	if err := json.Unmarshal(data, &obj); err != nil {
		glog.V(2).Infof("maybeJSONToTable: Not JSON, returning as plain text")
		var sb strings.Builder
		fallbackPlainTemplate.Execute(&sb, string(data))
		return sb.String()
	}

	return renderJSONNode(obj, "")
}

func wrapString(s string, limit int) string {
	if len(s) <= limit {
		return s
	}
	var sb strings.Builder
	for i, r := range s {
		if i > 0 && i%limit == 0 {
			sb.WriteRune('\n')
		}
		sb.WriteRune(r)
	}
	return sb.String()
}

func renderWrapped(s string, limit int) template.HTML {
	var sb strings.Builder
	wrappedValueTemplate.Execute(&sb, wrapString(s, limit))
	return template.HTML(sb.String())
}

func renderJSONNode(node interface{}, keyName string) string {
	var sb strings.Builder
	switch v := node.(type) {
	case map[string]interface{}:
		if len(v) == 0 {
			return "{}"
		}

		type entry struct {
			Key   string
			Value template.HTML
		}
		var entries []entry
		var keys []string
		for k := range v {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			entries = append(entries, entry{
				Key:   k,
				Value: template.HTML(renderJSONNode(v[k], k)),
			})
		}
		jsonMapTemplate.Execute(&sb, entries)
		return sb.String()

	case []interface{}:
		if len(v) == 0 {
			return "[]"
		}
		type entry struct {
			Index int
			Value template.HTML
		}
		var entries []entry
		for i, val := range v {
			entries = append(entries, entry{
				Index: i,
				Value: template.HTML(renderJSONNode(val, "")),
			})
		}
		jsonArrayTemplate.Execute(&sb, entries)
		return sb.String()

	case string:
		lowerKey := strings.ToLower(keyName)
		if lowerKey == "certificate" || lowerKey == "signature" {
			return string(renderWrapped(v, 40))
		}
		if lowerKey == "value" || lowerKey == "highest_accepted_value" {
			if decoded, err := base64.StdEncoding.DecodeString(v); err == nil && len(decoded) > 0 {
				var nested any
				if err := json.Unmarshal(decoded, &nested); err == nil {
					return renderJSONNode(nested, "")
				}
				if utf8.Valid(decoded) {
					return html.EscapeString(string(decoded))
				}
			}
		}
		return html.EscapeString(v)
	case float64:
		return fmt.Sprintf("%v", v)
	case bool:
		return fmt.Sprintf("%t", v)
	case nil:
		return "<em>null</em>"
	default:
		return html.EscapeString(fmt.Sprintf("%v", v))
	}
}

func (s *HTTPServer) handleSystem(w http.ResponseWriter, r *http.Request) {
	base, err := s.prepareBaseData("System Introspection", "system")
	if err != nil {
		http.Error(w, "Failed to prepare base data", http.StatusInternalServerError)
		return
	}

	var m runtime.MemStats
	runtime.ReadMemStats(&m)

	numGoroutines := runtime.NumGoroutine()
	numCPU := runtime.NumCPU()

	data := SystemData{
		BaseData:      base,
		NumCPU:        numCPU,
		NumGoroutines: numGoroutines,
		Alloc:         m.Alloc,
		AllocMB:       float64(m.Alloc) / (1024 * 1024),
		TotalAlloc:    m.TotalAlloc,
		TotalAllocMB:  float64(m.TotalAlloc) / (1024 * 1024),
		Sys:           m.Sys,
		SysMB:         float64(m.Sys) / (1024 * 1024),
		NumGC:         m.NumGC,
	}

	if r.URL.Query().Get("dump") == "goroutines" {
		data.ShowDump = true

		// Capture stack dump
		var sb strings.Builder
		pprof.Lookup("goroutine").WriteTo(&sb, 1)
		data.Dump = sb.String()
	}

	s.renderPage(w, "system.html", data)
}

func (s *HTTPServer) handleUserAPIShutdown(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Redirect(w, r, "/userapi", http.StatusSeeOther)
		return
	}
	if rejectCrossOriginPost(w, r) || !parseBoundedForm(w, r) {
		return
	}

	s.runUserAPIOp(w, r, "Shutdown", "node", func(ctx context.Context) (string, string, string, error) {
		resp, err := s.userAPI.Shutdown(ctx, &paxosv1.ShutdownRequest{})
		if err != nil {
			return "", "", "", err
		}
		if !resp.Success {
			return "", "", "", fmt.Errorf("%s", resp.Message)
		}
		return "", "", resp.Message, nil
	})
}
