// SPDX-License-Identifier: Apache-2.0

package state

import (
	"bytes"
	"crypto/x509"
	"database/sql"
	"fmt"
	"math"
	"strings"
	"sync"

	"github.com/filmil/synod/internal/constants"
	"github.com/filmil/synod/internal/identity"
	"github.com/filmil/synod/internal/validate"
	"github.com/golang/glog"
	_ "github.com/mattn/go-sqlite3"

	paxosv1 "github.com/filmil/synod/proto/paxos/v1"
)

const (
	schemaVersion       = 1
	maxPeersMapRawBytes = 4 << 20
)

// ValidateKey delegates to validate.ValidateKey, ensuring key is a valid
// absolute Unix-style path conforming to Synod's strict rune and segment
// allowlist.
func ValidateKey(key string) error {
	return validate.ValidateKey(key)
}

// ValidateSlotKey delegates to validate.ValidateSlotKey, validating plain KV
// keys and versioned Paxos slot keys ("<key>@<version>").
//
// Parameters:
//   - slotKey: plain KV key or versioned slot key to validate.
//
// Returns nil if slotKey is valid, or an error otherwise.
func ValidateSlotKey(slotKey string) error {
	return validate.ValidateSlotKey(slotKey)
}

// Store manages the persistence of agent state, including Paxos variables,
// Key-Value data, cluster membership, and a message log. It is backed by SQLite.
type Store struct {
	db *sql.DB
	mu sync.RWMutex

	// In-memory cache of cluster membership hydrated from /_internal/peers in SQLite.
	members map[string]PeerInfo

	// Identity of the agent
	ident *identity.Identity

	// In-memory pub/sub watchers for Watch RPC
	watchMu       sync.Mutex
	nextWatcherID uint64
	watchers      map[uint64]*kvWatcher
}

const defaultWatchBufferSize = 256

type kvWatcher struct {
	prefix            string
	ch                chan KVEntry
	overflowCh        chan struct{}
	hasOverflowReader bool
}

// NewStore initializes a new Store, creating the necessary database files and schema.
func NewStore(stateDir string) (*Store, error) {
	if stateDir == "" {
		return nil, fmt.Errorf("state directory is required")
	}

	dbPath, err := validate.EnsureSafeSQLitePath(stateDir, "paxos.db")
	if err != nil {
		return nil, fmt.Errorf("unsafe state path: %w", err)
	}
	db, err := sql.Open("sqlite3", dbPath)
	if err != nil {
		return nil, fmt.Errorf("failed to open database: %w", err)
	}

	// Limit to a single pooled connection with no idle/lifetime recycling so
	// connection-scoped EXCLUSIVE/WAL pragmas stay active for the Store lifetime.
	db.SetMaxOpenConns(1)
	db.SetConnMaxLifetime(0)
	db.SetConnMaxIdleTime(0)

	// Set and verify SQLite exclusive locking, WAL journaling, and FULL
	// synchronous durability pragmas. SQLite returns the resulting mode string
	// rather than raising an error when it refuses to switch modes.
	var lockingMode string
	if err := db.QueryRow("PRAGMA locking_mode = EXCLUSIVE;").Scan(&lockingMode); err != nil {
		db.Close()
		return nil, fmt.Errorf("failed to set exclusive locking mode: %w", err)
	}
	if strings.ToLower(lockingMode) != "exclusive" {
		db.Close()
		return nil, fmt.Errorf("failed to enter exclusive locking mode: got %q, want \"exclusive\"", lockingMode)
	}
	var journalMode string
	if err := db.QueryRow("PRAGMA journal_mode = WAL;").Scan(&journalMode); err != nil {
		db.Close()
		return nil, fmt.Errorf("failed to enable WAL journal mode: %w", err)
	}
	if strings.ToLower(journalMode) != "wal" {
		db.Close()
		return nil, fmt.Errorf("failed to enter WAL journal mode: got %q, want \"wal\"", journalMode)
	}
	if _, err := db.Exec("PRAGMA synchronous = FULL;"); err != nil {
		db.Close()
		return nil, fmt.Errorf("failed to set synchronous = FULL: %w", err)
	}
	var syncMode int
	if err := db.QueryRow("PRAGMA synchronous;").Scan(&syncMode); err != nil {
		db.Close()
		return nil, fmt.Errorf("failed to query synchronous mode: %w", err)
	}
	if syncMode != 2 {
		db.Close()
		return nil, fmt.Errorf("failed to enable FULL synchronous mode: got %d, want 2", syncMode)
	}
	if err := validate.TightenSQLiteSidecars(dbPath); err != nil {
		db.Close()
		return nil, fmt.Errorf("unsafe SQLite sidecar files: %w", err)
	}

	s := &Store{
		db:       db,
		members:  make(map[string]PeerInfo),
		watchers: make(map[uint64]*kvWatcher),
	}
	if err := s.init(); err != nil {
		db.Close()
		return nil, err
	}

	return s, nil
}

func (s *Store) init() error {
	// Check if schema_version table exists
	var tableName string
	err := s.db.QueryRow("SELECT name FROM sqlite_master WHERE type='table' AND name='schema_version'").Scan(&tableName)
	if err == sql.ErrNoRows {
		// Table doesn't exist, this is a fresh database (or one from before versioning was added)
		// We'll proceed with creating all tables, including schema_version.
	} else if err != nil {
		return fmt.Errorf("failed to check for schema_version table: %w", err)
	} else {
		// Table exists, check the version
		var currentVersion int
		err = s.db.QueryRow("SELECT version FROM schema_version LIMIT 1").Scan(&currentVersion)
		if err != nil {
			return fmt.Errorf("failed to read schema version: %w", err)
		}
		if currentVersion != schemaVersion {
			return fmt.Errorf("schema version mismatch: expected %d, got %d. Please clear your state directory or run migrations", schemaVersion, currentVersion)
		}
	}

	schema := `
	CREATE TABLE IF NOT EXISTS schema_version (
		version INTEGER PRIMARY KEY
	);

	CREATE TABLE IF NOT EXISTS agent_info (
		key TEXT PRIMARY KEY,
		value TEXT
	);

	CREATE TABLE IF NOT EXISTS acceptor_state (
		key TEXT PRIMARY KEY,
		promised_id_num INTEGER,
		promised_id_agent TEXT,
		accepted_id_num INTEGER,
		accepted_id_agent TEXT,
		accepted_value BLOB
	);

	CREATE TABLE IF NOT EXISTS kv_store (
		key TEXT PRIMARY KEY,
		value BLOB,
		type TEXT,
		version INTEGER,
		deleted BOOLEAN DEFAULT FALSE
	);

	CREATE TABLE IF NOT EXISTS message_log (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		timestamp DATETIME DEFAULT CURRENT_TIMESTAMP,
		type TEXT,
		sender TEXT,
		receiver TEXT,
		message BLOB,
		reply BLOB
	);
	`
	if _, err := s.db.Exec(schema); err != nil {
		return fmt.Errorf("failed to initialize database schema: %w", err)
	}

	// Insert the current version if it doesn't exist (e.g. fresh DB)
	if _, err := s.db.Exec("INSERT OR IGNORE INTO schema_version (version) VALUES (?)", schemaVersion); err != nil {
		return fmt.Errorf("failed to set schema version: %w", err)
	}

	// Hydrate in-memory membership cache from persisted /_internal/peers.
	var peersRaw []byte
	var peersDeleted bool
	err = s.db.QueryRow("SELECT value, deleted FROM kv_store WHERE key = ?", constants.PeersKey).Scan(&peersRaw, &peersDeleted)
	if err == nil && !peersDeleted && len(peersRaw) > 0 {
		peers, parseErr := ParsePeersMap(peersRaw)
		if parseErr != nil {
			return fmt.Errorf("failed to unmarshal persisted %s: %w", constants.PeersKey, parseErr)
		}
		s.members = peers
	} else if err != nil && err != sql.ErrNoRows {
		return fmt.Errorf("failed to load persisted %s: %w", constants.PeersKey, err)
	}

	return nil
}

// InitializeAgentID retrieves the persistent agent ID and short name for this node.
// It also initializes the cryptographic identity for this agent if it doesn't exist.
func (s *Store) InitializeAgentID(passphrase string) (string, string, error) {
	ident, err := s.GetIdentity(passphrase)
	if err != nil {
		return "", "", fmt.Errorf("failed to get cryptographic identity: %w", err)
	}

	agentID := ident.AgentID()

	var id, shortName string
	err = s.db.QueryRow("SELECT value FROM agent_info WHERE key = 'agent_id'").Scan(&id)
	err2 := s.db.QueryRow("SELECT value FROM agent_info WHERE key = 'short_name'").Scan(&shortName)

	if err == sql.ErrNoRows || err2 == sql.ErrNoRows {
		if id != agentID {
			if _, e := s.db.Exec("INSERT INTO agent_info (key, value) VALUES ('agent_id', ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value", agentID); e != nil {
				return "", "", fmt.Errorf("failed to insert new agent ID: %w", e)
			}
			glog.Infof("Set agent ID to: %s", agentID)
		}
		if shortName == "" {
			shortName = "PendingName" // We will replace this with a real name via the caller
			if _, e := s.db.Exec("INSERT INTO agent_info (key, value) VALUES ('short_name', ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value", shortName); e != nil {
				return "", "", fmt.Errorf("failed to insert new short name: %w", e)
			}
		}
		return agentID, shortName, nil
	} else if err != nil {
		return "", "", fmt.Errorf("failed to query agent ID: %w", err)
	} else if err2 != nil {
		return "", "", fmt.Errorf("failed to query short name: %w", err2)
	}

	if id != agentID {
		glog.Infof("Updating stored agent ID from %s to %s to match cryptographic identity", id, agentID)
		if _, e := s.db.Exec("UPDATE agent_info SET value = ? WHERE key = 'agent_id'", agentID); e != nil {
			return "", "", fmt.Errorf("failed to update agent ID: %w", e)
		}
	}

	return agentID, shortName, nil
}

// GetAgentID returns the established agent ID.
func (s *Store) GetAgentID() (string, error) {
	if s.ident != nil {
		return s.ident.AgentID(), nil
	}
	var id string
	err := s.db.QueryRow("SELECT value FROM agent_info WHERE key = 'agent_id'").Scan(&id)
	if err != nil {
		return "", err
	}
	return id, nil
}

// GetShortName returns the established short name for this agent.
func (s *Store) GetShortName() (string, error) {
	var shortName string
	err := s.db.QueryRow("SELECT value FROM agent_info WHERE key = 'short_name'").Scan(&shortName)
	if err != nil {
		return "", err
	}
	return shortName, nil
}

// GetIdentity retrieves the cryptographic identity for this agent.
func (s *Store) GetIdentity(passphrase string) (*identity.Identity, error) {
	if s.ident != nil {
		return s.ident, nil
	}

	var certPEM, keyPEM []byte
	err := s.db.QueryRow("SELECT value FROM agent_info WHERE key = 'identity_cert'").Scan(&certPEM)
	err2 := s.db.QueryRow("SELECT value FROM agent_info WHERE key = 'identity_key'").Scan(&keyPEM)

	if err == sql.ErrNoRows || err2 == sql.ErrNoRows {
		glog.Info("Generating new cryptographic identity")
		ident, err := identity.Generate("Synod Agent") // Default name, caller can update shortName
		if err != nil {
			return nil, err
		}
		if err := s.SaveIdentity(ident, passphrase); err != nil {
			return nil, err
		}
		s.ident = ident
		return ident, nil
	} else if err != nil {
		return nil, fmt.Errorf("failed to query identity certificate: %w", err)
	} else if err2 != nil {
		return nil, fmt.Errorf("failed to query identity key: %w", err2)
	}

	cert, err := identity.UnmarshalCertificate(certPEM)
	if err != nil {
		return nil, fmt.Errorf("failed to unmarshal certificate: %w", err)
	}

	key, err := identity.UnmarshalPrivateKey(keyPEM, passphrase)
	if err != nil {
		return nil, fmt.Errorf("failed to unmarshal private key: %w", err)
	}

	s.ident = &identity.Identity{
		Certificate: cert,
		PrivateKey:  key,
	}
	return s.ident, nil
}

// SaveIdentity saves the cryptographic identity for this agent to the store.
func (s *Store) SaveIdentity(ident *identity.Identity, passphrase string) error {
	certPEM := identity.MarshalCertificate(ident.Certificate)
	keyPEM, err := identity.MarshalPrivateKey(ident.PrivateKey, passphrase)
	if err != nil {
		return fmt.Errorf("failed to marshal private key: %w", err)
	}

	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if _, err := tx.Exec("INSERT INTO agent_info (key, value) VALUES ('identity_cert', ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value", certPEM); err != nil {
		return fmt.Errorf("failed to save identity certificate: %w", err)
	}
	if _, err := tx.Exec("INSERT INTO agent_info (key, value) VALUES ('identity_key', ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value", keyPEM); err != nil {
		return fmt.Errorf("failed to save identity key: %w", err)
	}

	return tx.Commit()
}

// SetShortName validates and updates the human-readable short name for this node.
func (s *Store) SetShortName(shortName string) error {
	if err := validate.ValidateShortName(shortName); err != nil {
		return err
	}
	_, err := s.db.Exec("INSERT INTO agent_info (key, value) VALUES ('short_name', ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value", shortName)
	if err != nil {
		return fmt.Errorf("failed to set short name: %w", err)
	}
	return nil
}

// Close closes the underlying database connection.
func (s *Store) Close() error {
	return s.db.Close()
}

func compareProposalID(a, b *paxosv1.ProposalID) int {
	if a == nil && b == nil {
		return 0
	}
	if a == nil {
		return -1
	}
	if b == nil {
		return 1
	}
	if a.Number < b.Number {
		return -1
	}
	if a.Number > b.Number {
		return 1
	}
	switch {
	case a.AgentId < b.AgentId:
		return -1
	case a.AgentId > b.AgentId:
		return 1
	default:
		return 0
	}
}

type sqlQueryer interface {
	QueryRow(query string, args ...any) *sql.Row
}

func (s *Store) getAcceptorStateWith(q sqlQueryer, key string) (promisedID *paxosv1.ProposalID, acceptedID *paxosv1.ProposalID, acceptedValue []byte, err error) {
	var pIDNum, aIDNum sql.NullInt64
	var pIDAgent, aIDAgent sql.NullString

	err = q.QueryRow(`
		SELECT promised_id_num, promised_id_agent, accepted_id_num, accepted_id_agent, accepted_value
		FROM acceptor_state WHERE key = ?`, key).Scan(
		&pIDNum, &pIDAgent, &aIDNum, &aIDAgent, &acceptedValue)

	if err == sql.ErrNoRows {
		return nil, nil, nil, nil
	}
	if err != nil {
		return nil, nil, nil, err
	}

	if pIDNum.Valid {
		promisedID = &paxosv1.ProposalID{Number: uint64(pIDNum.Int64), AgentId: pIDAgent.String}
	}
	if aIDNum.Valid {
		acceptedID = &paxosv1.ProposalID{Number: uint64(aIDNum.Int64), AgentId: aIDAgent.String}
	}

	return promisedID, acceptedID, acceptedValue, nil
}

func (s *Store) getAcceptorStateLocked(key string) (promisedID *paxosv1.ProposalID, acceptedID *paxosv1.ProposalID, acceptedValue []byte, err error) {
	return s.getAcceptorStateWith(s.db, key)
}

// GetAcceptorState retrieves the highest promised and accepted proposal IDs, and the
// accepted value for a given key.
func (s *Store) GetAcceptorState(key string) (promisedID *paxosv1.ProposalID, acceptedID *paxosv1.ProposalID, acceptedValue []byte, err error) {
	if err := ValidateSlotKey(key); err != nil {
		return nil, nil, nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.getAcceptorStateLocked(key)
}

// MaxAcceptorProposalNumber returns the largest proposal number persisted in
// acceptor_state across both promised_id_num and accepted_id_num so a restarted
// Proposer can seed its ballot counter monotonically without regressing to 1.
// SetPromisedID and SetAcceptedValue enforce Number <= math.MaxInt64, and any
// negative legacy SQLite value is clamped to 0.
//
// Returns 0 when acceptor_state is empty (or contains only non-positive
// numbers), or an error if the SQLite query fails.
func (s *Store) MaxAcceptorProposalNumber() (uint64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var maxPromised, maxAccepted int64
	if err := s.db.QueryRow(`
		SELECT COALESCE(MAX(promised_id_num), 0), COALESCE(MAX(accepted_id_num), 0)
		FROM acceptor_state`).Scan(&maxPromised, &maxAccepted); err != nil {
		return 0, fmt.Errorf("failed to query max acceptor proposal number: %w", err)
	}
	if maxPromised < 0 {
		maxPromised = 0
	}
	if maxAccepted < 0 {
		maxAccepted = 0
	}
	return max(uint64(maxPromised), uint64(maxAccepted)), nil
}

// SetPromisedID records a promise not to accept proposals with a lower ID for a given key.
// It never lowers an existing higher promise.
func (s *Store) SetPromisedID(key string, id *paxosv1.ProposalID) error {
	if err := ValidateSlotKey(key); err != nil {
		return err
	}
	if id == nil {
		return fmt.Errorf("proposal ID is required")
	}
	if id.Number > math.MaxInt64 {
		return fmt.Errorf("proposal ID number %d exceeds int64 range", id.Number)
	}
	if id.AgentId != "" {
		if err := validate.ValidateIdentifier(id.AgentId); err != nil {
			return fmt.Errorf("invalid proposal agent_id: %w", err)
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	curPromised, _, _, err := s.getAcceptorStateLocked(key)
	if err != nil {
		return fmt.Errorf("failed to read acceptor state: %w", err)
	}
	if compareProposalID(id, curPromised) <= 0 {
		return nil
	}

	_, err = s.db.Exec(`
		INSERT INTO acceptor_state (key, promised_id_num, promised_id_agent)
		VALUES (?, ?, ?)
		ON CONFLICT(key) DO UPDATE SET
			promised_id_num = excluded.promised_id_num,
			promised_id_agent = excluded.promised_id_agent`,
		key, int64(id.Number), id.AgentId)
	if err != nil {
		return fmt.Errorf("failed to set promised ID: %w", err)
	}
	return nil
}

// SetPromisedIDAndLog atomically records a higher promised ProposalID (never
// lowering an existing higher promise) and appends a message_log entry in a
// single SQLite transaction.
//
// Parameters:
//   - key: validated absolute Unix-style Paxos slot key.
//   - id: non-nil ProposalID with Number <= math.MaxInt64.
//   - msgType: message classification (e.g., "Prepare").
//   - sender: agent ID that sent the request.
//   - receiver: agent ID that handled the request.
//   - message: serialized request payload bytes for message_log.
//   - reply: serialized response payload bytes for message_log.
//
// Returns nil on commit, or an error if key/id validation or SQLite operations
// fail (rolling back both writes).
func (s *Store) SetPromisedIDAndLog(key string, id *paxosv1.ProposalID, msgType, sender, receiver string, message, reply []byte) error {
	if err := ValidateSlotKey(key); err != nil {
		return err
	}
	if id == nil {
		return fmt.Errorf("proposal ID is required")
	}
	if id.Number > math.MaxInt64 {
		return fmt.Errorf("proposal ID number %d exceeds int64 range", id.Number)
	}
	if id.AgentId != "" {
		if err := validate.ValidateIdentifier(id.AgentId); err != nil {
			return fmt.Errorf("invalid proposal agent_id: %w", err)
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.db.Begin()
	if err != nil {
		return fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer tx.Rollback()

	curPromised, _, _, err := s.getAcceptorStateWith(tx, key)
	if err != nil {
		return fmt.Errorf("failed to read acceptor state: %w", err)
	}
	if compareProposalID(id, curPromised) > 0 {
		if _, err := tx.Exec(`
			INSERT INTO acceptor_state (key, promised_id_num, promised_id_agent)
			VALUES (?, ?, ?)
			ON CONFLICT(key) DO UPDATE SET
				promised_id_num = excluded.promised_id_num,
				promised_id_agent = excluded.promised_id_agent`,
			key, int64(id.Number), id.AgentId); err != nil {
			return fmt.Errorf("failed to set promised ID: %w", err)
		}
	}
	if _, err := tx.Exec(`
		INSERT INTO message_log (type, sender, receiver, message, reply)
		VALUES (?, ?, ?, ?, ?)`,
		msgType, sender, receiver, message, reply); err != nil {
		return fmt.Errorf("failed to log message: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("failed to commit promised ID and log: %w", err)
	}
	return nil
}

// SetAcceptedValue records the acceptance of a proposal for a given key.
// To uphold Paxos P2b and prevent equivocation, calls with id < promised_id or
// id <= accepted_id are ignored without mutating persisted state.
func (s *Store) SetAcceptedValue(key string, id *paxosv1.ProposalID, value []byte) error {
	if err := ValidateSlotKey(key); err != nil {
		return err
	}
	if id == nil {
		return fmt.Errorf("proposal ID is required")
	}
	if id.Number > math.MaxInt64 {
		return fmt.Errorf("proposal ID number %d exceeds int64 range", id.Number)
	}
	if id.AgentId != "" {
		if err := validate.ValidateIdentifier(id.AgentId); err != nil {
			return fmt.Errorf("invalid proposal agent_id: %w", err)
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	curPromised, curAccepted, _, err := s.getAcceptorStateLocked(key)
	if err != nil {
		return fmt.Errorf("failed to read acceptor state: %w", err)
	}
	if compareProposalID(id, curPromised) < 0 {
		return nil
	}
	if curAccepted != nil && compareProposalID(id, curAccepted) <= 0 {
		return nil
	}

	_, err = s.db.Exec(`
		INSERT INTO acceptor_state (key, promised_id_num, promised_id_agent, accepted_id_num, accepted_id_agent, accepted_value)
		VALUES (?, ?, ?, ?, ?, ?)
		ON CONFLICT(key) DO UPDATE SET
			promised_id_num = excluded.promised_id_num,
			promised_id_agent = excluded.promised_id_agent,
			accepted_id_num = excluded.accepted_id_num,
			accepted_id_agent = excluded.accepted_id_agent,
			accepted_value = excluded.accepted_value`,
		key, int64(id.Number), id.AgentId, int64(id.Number), id.AgentId, value)
	if err != nil {
		return fmt.Errorf("failed to set accepted value: %w", err)
	}
	return nil
}

// SetAcceptedValueAndLog atomically records an accepted proposal (enforcing
// Paxos P2b so calls with id < promised_id or id <= accepted_id do not mutate
// acceptor_state) and appends a message_log entry in a single SQLite
// transaction.
//
// Parameters:
//   - key: validated absolute Unix-style Paxos slot key.
//   - id: non-nil ProposalID with Number <= math.MaxInt64.
//   - value: accepted raw value bytes.
//   - msgType: message classification (e.g., "Accept").
//   - sender: agent ID that sent the request.
//   - receiver: agent ID that handled the request.
//   - message: serialized request payload bytes for message_log.
//   - reply: serialized response payload bytes for message_log.
//
// Returns nil on commit, or an error if key/id validation or SQLite operations
// fail (rolling back both writes).
func (s *Store) SetAcceptedValueAndLog(key string, id *paxosv1.ProposalID, value []byte, msgType, sender, receiver string, message, reply []byte) error {
	if err := ValidateSlotKey(key); err != nil {
		return err
	}
	if id == nil {
		return fmt.Errorf("proposal ID is required")
	}
	if id.Number > math.MaxInt64 {
		return fmt.Errorf("proposal ID number %d exceeds int64 range", id.Number)
	}
	if id.AgentId != "" {
		if err := validate.ValidateIdentifier(id.AgentId); err != nil {
			return fmt.Errorf("invalid proposal agent_id: %w", err)
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.db.Begin()
	if err != nil {
		return fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer tx.Rollback()

	curPromised, curAccepted, _, err := s.getAcceptorStateWith(tx, key)
	if err != nil {
		return fmt.Errorf("failed to read acceptor state: %w", err)
	}
	if compareProposalID(id, curPromised) >= 0 && (curAccepted == nil || compareProposalID(id, curAccepted) > 0) {
		if _, err := tx.Exec(`
			INSERT INTO acceptor_state (key, promised_id_num, promised_id_agent, accepted_id_num, accepted_id_agent, accepted_value)
			VALUES (?, ?, ?, ?, ?, ?)
			ON CONFLICT(key) DO UPDATE SET
				promised_id_num = excluded.promised_id_num,
				promised_id_agent = excluded.promised_id_agent,
				accepted_id_num = excluded.accepted_id_num,
				accepted_id_agent = excluded.accepted_id_agent,
				accepted_value = excluded.accepted_value`,
			key, int64(id.Number), id.AgentId, int64(id.Number), id.AgentId, value); err != nil {
			return fmt.Errorf("failed to set accepted value: %w", err)
		}
	}
	if _, err := tx.Exec(`
		INSERT INTO message_log (type, sender, receiver, message, reply)
		VALUES (?, ?, ?, ?, ?)`,
		msgType, sender, receiver, message, reply); err != nil {
		return fmt.Errorf("failed to log message: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("failed to commit accepted value and log: %w", err)
	}
	return nil
}

// PeerInfo contains metadata about a cluster member.
type PeerInfo struct {
	// ShortName is the human-readable name of the peer.
	ShortName string `json:"short_name"`
	// GRPCAddr is the gRPC host:port for the peer.
	GRPCAddr string `json:"grpc_addr"`
	// HTTPURL is the HTTP dashboard URL for the peer.
	HTTPURL string `json:"http_url"`
	// Certificate is the DER-encoded X.509 certificate of the peer.
	Certificate []byte `json:"certificate"`
}

// Equal checks if two PeerInfo structs are identical.
func (p PeerInfo) Equal(other PeerInfo) bool {
	if p.ShortName != other.ShortName || p.GRPCAddr != other.GRPCAddr || p.HTTPURL != other.HTTPURL {
		return false
	}
	return bytes.Equal(p.Certificate, other.Certificate)
}

// AddMember validates agentID and info's non-empty ShortName, GRPCAddr, and
// HTTPURL, then adds or updates a peer in the in-memory membership map.
func (s *Store) AddMember(agentID string, info PeerInfo) error {
	if err := validate.ValidateIdentifier(agentID); err != nil {
		return fmt.Errorf("invalid member agent_id: %w", err)
	}
	if info.ShortName != "" {
		if err := validate.ValidateShortName(info.ShortName); err != nil {
			return fmt.Errorf("invalid member short_name: %w", err)
		}
	}
	if info.GRPCAddr != "" {
		if _, err := validate.ValidatePeerAddr(info.GRPCAddr); err != nil {
			return fmt.Errorf("invalid member grpc_addr: %w", err)
		}
	}
	if info.HTTPURL != "" {
		if _, err := validate.ValidateHTTPURL(info.HTTPURL); err != nil {
			return fmt.Errorf("invalid member http_url: %w", err)
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.members[agentID] = info
	return nil
}

// RemoveMember removes a peer from the in-memory membership map.
func (s *Store) RemoveMember(agentID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.members, agentID)
	return nil
}

// SetMembers atomically replaces the in-memory membership map.
func (s *Store) SetMembers(peers map[string]PeerInfo) {
	s.mu.Lock()
	defer s.mu.Unlock()
	copied := make(map[string]PeerInfo, len(peers))
	for id, info := range peers {
		copied[id] = info
	}
	s.members = copied
}

// GetMembers returns a snapshot of the in-memory membership map.
func (s *Store) GetMembers() (map[string]PeerInfo, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	members := make(map[string]PeerInfo, len(s.members))
	for id, info := range s.members {
		members[id] = info
	}
	return members, nil
}

// Subscribe registers a watcher for committed KV updates matching prefix.
// Events that arrive while the defaultWatchBufferSize (256) channel is full are
// dropped with a warning; callers that need overflow recovery should use
// SubscribeWithOverflow instead. The returned cancel function unsubscribes and
// closes the channel.
func (s *Store) Subscribe(prefix string) (<-chan KVEntry, func()) {
	ch, _, unsub := s.subscribe(prefix, false)
	return ch, unsub
}

// SubscribeWithOverflow registers a watcher for committed KV updates matching
// prefix with a bounded channel plus a coalesced overflow notification channel.
// Whenever the events channel is full, notifyWatchers signals overflow without
// blocking so callers such as Watch can rescan SQLite and converge to the
// latest committed version per key (intermediate overwritten versions during an
// overflow burst coalesce to the latest version).
//
// Parameters:
//   - prefix: key prefix matched via strings.HasPrefix on committed keys.
//
// Returns:
//   - events: buffered channel (capacity defaultWatchBufferSize) of committed
//     KVEntry values, closed when cancel is invoked.
//   - overflow: buffer-1 channel signaled non-blockingly whenever an event
//     could not fit in events. It is left open on cancel so callers terminate
//     on context cancellation or closure of events.
//   - cancel: idempotent function removing the watcher and closing events.
func (s *Store) SubscribeWithOverflow(prefix string) (events <-chan KVEntry, overflow <-chan struct{}, cancel func()) {
	return s.subscribe(prefix, true)
}

func (s *Store) subscribe(prefix string, hasOverflowReader bool) (events <-chan KVEntry, overflow <-chan struct{}, cancel func()) {
	s.watchMu.Lock()
	defer s.watchMu.Unlock()
	id := s.nextWatcherID
	s.nextWatcherID++
	w := &kvWatcher{
		prefix:            prefix,
		ch:                make(chan KVEntry, defaultWatchBufferSize),
		hasOverflowReader: hasOverflowReader,
	}
	if hasOverflowReader {
		w.overflowCh = make(chan struct{}, 1)
	}
	s.watchers[id] = w
	unsub := func() {
		s.watchMu.Lock()
		defer s.watchMu.Unlock()
		if existing, ok := s.watchers[id]; ok {
			delete(s.watchers, id)
			close(existing.ch)
		}
	}
	return w.ch, w.overflowCh, unsub
}

func (s *Store) notifyWatchers(entry KVEntry) {
	s.watchMu.Lock()
	defer s.watchMu.Unlock()
	for _, w := range s.watchers {
		if strings.HasPrefix(entry.Key, w.prefix) {
			select {
			case w.ch <- entry:
			default:
				if w.hasOverflowReader {
					select {
					case w.overflowCh <- struct{}{}:
					default:
					}
					glog.V(2).Infof("Store: watch buffer full for %s on %s; signaled overflow resync", entry.Key, w.prefix)
				} else {
					glog.Warningf("Store: dropping watch event for %s (slow subscriber on %s)", entry.Key, w.prefix)
				}
			}
		}
	}
}

// ValidatePeersMap validates every entry in a cluster membership map. Map keys
// must pass ValidateIdentifier. Optional PeerInfo fields (ShortName, GRPCAddr,
// HTTPURL, and Certificate) are validated whenever non-empty: GRPCAddr and
// HTTPURL must be canonical and unique across distinct peers (including
// dual-stack loopback aliases), and Certificate must be canonical DER bytes
// passing VerifyAgentIdentityCertStatic whose AgentID matches the map key.
//
// Parameters:
//   - peers: membership map keyed by agent ID to validate.
//
// Returns nil if every entry satisfies all invariants, or an error describing
// the first violation.
func ValidatePeersMap(peers map[string]PeerInfo) error {
	seenGRPC := make(map[string]string, len(peers))
	seenHTTP := make(map[string]string, len(peers))
	for id, info := range peers {
		if err := validate.ValidateIdentifier(id); err != nil {
			return fmt.Errorf("invalid peer agent_id %q: %w", id, err)
		}
		if info.ShortName != "" {
			if err := validate.ValidateShortName(info.ShortName); err != nil {
				return fmt.Errorf("invalid short_name for peer %s: %w", id, err)
			}
		}
		if info.GRPCAddr != "" {
			canon, err := validate.ValidatePeerAddr(info.GRPCAddr)
			if err != nil {
				return fmt.Errorf("invalid gRPC endpoint for peer %s: %w", id, err)
			}
			if canon != info.GRPCAddr {
				return fmt.Errorf("non-canonical gRPC endpoint for peer %s: got %q, want %q", id, info.GRPCAddr, canon)
			}
			epKey, err := validate.CanonicalEndpointKey(canon)
			if err != nil {
				return fmt.Errorf("invalid gRPC endpoint for peer %s: %w", id, err)
			}
			if otherID, dup := seenGRPC[epKey]; dup && otherID != id {
				return fmt.Errorf("duplicate peer gRPC endpoint %q for peers %s and %s", epKey, otherID, id)
			}
			seenGRPC[epKey] = id
		}
		if info.HTTPURL != "" {
			canonURL, err := validate.ValidateHTTPURL(info.HTTPURL)
			if err != nil {
				return fmt.Errorf("invalid HTTP URL for peer %s: %w", id, err)
			}
			if canonURL != info.HTTPURL {
				return fmt.Errorf("non-canonical HTTP URL for peer %s: got %q, want %q", id, info.HTTPURL, canonURL)
			}
			httpKey, err := validate.CanonicalHTTPURLKey(canonURL)
			if err != nil {
				return fmt.Errorf("invalid HTTP URL for peer %s: %w", id, err)
			}
			if otherID, dup := seenHTTP[httpKey]; dup && otherID != id {
				return fmt.Errorf("duplicate peer HTTP URL %q for peers %s and %s", httpKey, otherID, id)
			}
			seenHTTP[httpKey] = id
		}
		if len(info.Certificate) > 0 {
			cert, cErr := x509.ParseCertificate(info.Certificate)
			if cErr != nil || len(cert.Raw) != len(info.Certificate) {
				return fmt.Errorf("certificate for peer %s must be canonical DER bytes", id)
			}
			if err := validate.VerifyAgentIdentityCertStatic(cert); err != nil {
				return fmt.Errorf("invalid certificate for peer %s: %w", id, err)
			}
			if certID := (&identity.Identity{Certificate: cert}).AgentID(); certID != id {
				return fmt.Errorf("certificate agent_id %q does not match peer %s", certID, id)
			}
		}
	}
	return nil
}

// ParsePeersMap strictly decodes a /_internal/peers JSON object (rejecting
// unknown fields, trailing tokens, and oversized payloads), normalizing explicit
// JSON "null" to an empty map, and validates all entries with ValidatePeersMap.
//
// Parameters:
//   - raw: JSON bytes representing map[string]PeerInfo (or "null").
//
// Returns the validated membership map, or an error on schema or field violation.
func ParsePeersMap(raw []byte) (map[string]PeerInfo, error) {
	var peers map[string]PeerInfo
	if err := validate.DecodeJSONStrict(raw, maxPeersMapRawBytes, &peers); err != nil {
		return nil, err
	}
	if peers == nil {
		return make(map[string]PeerInfo), nil
	}
	if err := ValidatePeersMap(peers); err != nil {
		return nil, err
	}
	return peers, nil
}

// CommitKV saves a value to the Key-Value store after consensus is reached.
// If the value is empty, the entry is marked as deleted. Version must be in
// [1, math.MaxInt64], and valType must be "membership" for constants.PeersKey
// and "data" for all other keys.
func (s *Store) CommitKV(key string, value []byte, valType string, version uint64) error {
	_, err := s.CommitKVAndSeedAcceptor(key, value, valType, version, "", nil, nil)
	return err
}

// CommitKVAndSeedAcceptor atomically validates and commits a KV entry and,
// when slotKey is non-empty and kv_store actually advanced to version, seeds
// acceptor_state in the same SQLite transaction (enforcing Paxos P2b so an
// existing promised ballot > slotID or accepted ballot >= slotID is never
// overwritten; equal promised ballots with no accepted ballot >= slotID are
// allowed).
//
// Parameters:
//   - key: validated absolute Unix-style KV key.
//   - value: raw value bytes (empty marks the entry deleted).
//   - valType: "membership" iff key == constants.PeersKey, else "data".
//   - version: consensus version in [1, math.MaxInt64].
//   - slotKey: optional versioned acceptor slot key to seed on commit ("" skips;
//     when non-empty it must equal "<key>@<version>").
//   - slotID: proposal ID to record when slotKey is non-empty (must be non-nil
//     with Number <= math.MaxInt64).
//   - slotVal: raw acceptor slot bytes to persist when slotKey is seeded.
//
// Returns (true, nil) when kv_store advanced and committed, (false, nil) when
// version <= the persisted version (no-op leaving acceptor_state, members, and
// watchers untouched), or (false, err) on validation or SQLite error.
func (s *Store) CommitKVAndSeedAcceptor(key string, value []byte, valType string, version uint64, slotKey string, slotID *paxosv1.ProposalID, slotVal []byte) (bool, error) {
	if err := ValidateKey(key); err != nil {
		return false, err
	}
	if version == 0 {
		return false, fmt.Errorf("KV version must be >= 1")
	}
	if version > math.MaxInt64 {
		return false, fmt.Errorf("KV version %d exceeds int64 range", version)
	}
	expectedType := "data"
	if key == constants.PeersKey {
		expectedType = "membership"
	}
	if valType != expectedType {
		return false, fmt.Errorf("invalid KV type %q for key %s (want %q)", valType, key, expectedType)
	}
	if slotKey != "" {
		if err := ValidateSlotKey(slotKey); err != nil {
			return false, err
		}
		if wantSlot := fmt.Sprintf("%s@%d", key, version); slotKey != wantSlot {
			return false, fmt.Errorf("slot key %q does not match %q", slotKey, wantSlot)
		}
		if slotID == nil {
			return false, fmt.Errorf("proposal ID is required")
		}
		if slotID.Number > math.MaxInt64 {
			return false, fmt.Errorf("proposal ID number %d exceeds int64 range", slotID.Number)
		}
		if slotID.AgentId != "" {
			if err := validate.ValidateIdentifier(slotID.AgentId); err != nil {
				return false, fmt.Errorf("invalid proposal agent_id: %w", err)
			}
		}
	}
	deleted := len(value) == 0
	var parsedPeers map[string]PeerInfo
	if key == constants.PeersKey {
		if deleted {
			parsedPeers = make(map[string]PeerInfo)
		} else {
			var err error
			parsedPeers, err = ParsePeersMap(value)
			if err != nil {
				return false, fmt.Errorf("invalid %s JSON payload: %w", constants.PeersKey, err)
			}
		}
	}
	entry := KVEntry{
		Key:     key,
		Value:   append([]byte(nil), value...),
		Type:    valType,
		Version: version,
		Deleted: deleted,
	}

	committed, err := s.commitKVAndSeedAcceptorLocked(key, value, valType, version, deleted, parsedPeers, slotKey, slotID, slotVal)
	if err != nil || !committed {
		return committed, err
	}
	s.notifyWatchers(entry)
	return true, nil
}

// commitKVAndSeedAcceptorLocked executes the KV upsert and optional
// acceptor_state seed inside a single SQLite transaction while holding s.mu.
// Deferring s.mu.Unlock before deferring tx.Rollback ensures LIFO rollback
// always completes before s.mu is released.
func (s *Store) commitKVAndSeedAcceptorLocked(
	key string,
	value []byte,
	valType string,
	version uint64,
	deleted bool,
	parsedPeers map[string]PeerInfo,
	slotKey string,
	slotID *paxosv1.ProposalID,
	slotVal []byte,
) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	tx, err := s.db.Begin()
	if err != nil {
		return false, fmt.Errorf("failed to begin KV commit transaction: %w", err)
	}
	defer tx.Rollback()

	res, err := tx.Exec(`
		INSERT INTO kv_store (key, value, type, version, deleted) VALUES (?, ?, ?, ?, ?)
		ON CONFLICT(key) DO UPDATE SET
			value = excluded.value,
			type = excluded.type,
			version = excluded.version,
			deleted = excluded.deleted
		WHERE excluded.version > COALESCE(kv_store.version, 0)`,
		key, value, valType, int64(version), deleted)
	if err != nil {
		return false, fmt.Errorf("failed to commit KV: %w", err)
	}
	rows, raErr := res.RowsAffected()
	if raErr != nil {
		return false, fmt.Errorf("failed to check affected rows for %s: %w", key, raErr)
	}
	if rows == 0 {
		return false, nil
	}
	if slotKey != "" {
		curPromised, curAccepted, _, gErr := s.getAcceptorStateWith(tx, slotKey)
		if gErr != nil {
			return false, fmt.Errorf("failed to read acceptor state for %s: %w", slotKey, gErr)
		}
		if compareProposalID(slotID, curPromised) >= 0 && (curAccepted == nil || compareProposalID(slotID, curAccepted) > 0) {
			if _, aErr := tx.Exec(`
				INSERT INTO acceptor_state (key, promised_id_num, promised_id_agent, accepted_id_num, accepted_id_agent, accepted_value)
				VALUES (?, ?, ?, ?, ?, ?)
				ON CONFLICT(key) DO UPDATE SET
					promised_id_num = excluded.promised_id_num,
					promised_id_agent = excluded.promised_id_agent,
					accepted_id_num = excluded.accepted_id_num,
					accepted_id_agent = excluded.accepted_id_agent,
					accepted_value = excluded.accepted_value`,
				slotKey, int64(slotID.Number), slotID.AgentId, int64(slotID.Number), slotID.AgentId, slotVal); aErr != nil {
				return false, fmt.Errorf("failed to seed acceptor state for %s: %w", slotKey, aErr)
			}
		}
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("failed to commit KV transaction for %s: %w", key, err)
	}
	if key == constants.PeersKey {
		s.members = parsedPeers
	}
	return true, nil
}

// GetKVState returns a map of all keys and their corresponding consensus version numbers.
func (s *Store) GetKVState() (map[string]uint64, error) {
	rows, err := s.db.Query("SELECT key, version FROM kv_store")
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	keys := make(map[string]uint64)
	for rows.Next() {
		var k string
		var pn sql.NullInt64
		if err := rows.Scan(&k, &pn); err != nil {
			return nil, err
		}
		if pn.Valid {
			keys[k] = uint64(pn.Int64)
		} else {
			keys[k] = 0
		}
	}

	return keys, rows.Err()
}

// GetKVEntry retrieves the value, type, version, and deletion status of a specific key.
func (s *Store) GetKVEntry(key string) (value []byte, valType string, version uint64, deleted bool, err error) {
	if err := ValidateKey(key); err != nil {
		return nil, "", 0, false, err
	}

	var pn sql.NullInt64
	err = s.db.QueryRow("SELECT value, type, version, deleted FROM kv_store WHERE key = ?", key).Scan(&value, &valType, &pn, &deleted)
	if err == sql.ErrNoRows {
		return nil, "", 0, false, nil
	}
	if pn.Valid {
		version = uint64(pn.Int64)
	}
	return value, valType, version, deleted, err
}

// KVEntry represents a single entry in the Key-Value store.
type KVEntry struct {
	// Key is the unique identifier for the entry.
	Key string
	// Value is the raw byte content of the entry.
	Value []byte
	// Type classifies the entry (e.g., "data", "membership").
	Type string
	// Version is the consensus sequence number for this specific update.
	Version uint64
	// Deleted indicates whether this entry is marked as deleted.
	Deleted bool
}

func scanKVRows(rows *sql.Rows) ([]KVEntry, error) {
	var entries []KVEntry
	for rows.Next() {
		var e KVEntry
		var pn sql.NullInt64
		if err := rows.Scan(&e.Key, &e.Value, &e.Type, &pn, &e.Deleted); err != nil {
			return nil, err
		}
		if pn.Valid {
			e.Version = uint64(pn.Int64)
		}
		entries = append(entries, e)
	}
	return entries, rows.Err()
}

// GetAllKVs retrieves all non-deleted entries from the Key-Value store.
func (s *Store) GetAllKVs() ([]KVEntry, error) {
	rows, err := s.db.Query("SELECT key, value, type, version, deleted FROM kv_store WHERE deleted = FALSE ORDER BY key")
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	entries, err := scanKVRows(rows)
	if err != nil {
		return nil, err
	}

	return entries, nil
}

// prefixUpperBound returns the exclusive upper bound string for scanning keys
// matching prefix without byte overflow on trailing 0xFF bytes. It returns
// ("", false) when prefix is empty or every byte of prefix is 0xFF.
func prefixUpperBound(prefix string) (string, bool) {
	b := []byte(prefix)
	for i := len(b) - 1; i >= 0; i-- {
		if b[i] < 0xFF {
			b[i]++
			return string(b[:i+1]), true
		}
	}
	return "", false
}

// GetKVEntriesByPrefix retrieves entries from the Key-Value store whose keys
// start with prefix, ordered lexicographically by key.
//
// Parameters:
//   - prefix: validated absolute Unix-style key prefix (handles trailing 0xFF
//     bytes without wraparound).
//   - includeDeleted: when true, includes deletion tombstone rows (Deleted=true)
//     so callers such as Watch can replay deletions since a prior version.
//
// Returns the matching KVEntry slice, or an error if prefix validation or the
// SQLite query fails.
func (s *Store) GetKVEntriesByPrefix(prefix string, includeDeleted bool) ([]KVEntry, error) {
	if err := ValidateKey(prefix); err != nil {
		return nil, err
	}

	prefixEnd, hasUpper := prefixUpperBound(prefix)
	if !hasUpper {
		return nil, fmt.Errorf("failed to compute upper bound for prefix %q", prefix)
	}
	query := `
		SELECT key, value, type, version, deleted
		FROM kv_store
		WHERE key >= ? AND key < ?`
	if !includeDeleted {
		query += ` AND deleted = FALSE`
	}
	query += ` ORDER BY key`

	rows, err := s.db.Query(query, prefix, prefixEnd)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	return scanKVRows(rows)
}

// GetKVsByPrefix retrieves all non-deleted entries from the Key-Value store
// that start with the specified prefix.
func (s *Store) GetKVsByPrefix(prefix string) ([]KVEntry, error) {
	return s.GetKVEntriesByPrefix(prefix, false)
}

// LogMessage records an incoming or outgoing message and its reply to the database.
func (s *Store) LogMessage(msgType, sender, receiver string, message, reply []byte) error {
	_, err := s.db.Exec(`
		INSERT INTO message_log (type, sender, receiver, message, reply)
		VALUES (?, ?, ?, ?, ?)`,
		msgType, sender, receiver, message, reply)
	if err != nil {
		return fmt.Errorf("failed to log message: %w", err)
	}
	return nil
}

// LogEntry represents a single recorded message exchange.
type LogEntry struct {
	// ID is the sequential identifier for the log entry.
	ID int64
	// Timestamp is the time the message was recorded.
	Timestamp string
	// Type classifies the message (e.g., Prepare, Accept).
	Type string
	// Sender is the agent ID that initiated the message.
	Sender string
	// Receiver is the agent ID that received the message.
	Receiver string
	// Message contains a text representation of the request.
	Message string
	// Reply contains a text representation of the response.
	Reply string
}

// GetRecentMessages retrieves the most recent message log entries up to the specified limit.
func (s *Store) GetRecentMessages(limit int) ([]LogEntry, error) {
	rows, err := s.db.Query(`
		SELECT id, timestamp, type, sender, receiver, message, reply 
		FROM message_log ORDER BY id DESC LIMIT ?`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var entries []LogEntry
	for rows.Next() {
		var e LogEntry
		var msg, reply []byte
		if err := rows.Scan(&e.ID, &e.Timestamp, &e.Type, &e.Sender, &e.Receiver, &msg, &reply); err != nil {
			return nil, err
		}
		e.Message = string(msg)
		e.Reply = string(reply)
		entries = append(entries, e)
	}
	return entries, nil
}
