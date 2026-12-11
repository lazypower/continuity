package store

import (
	"crypto/rand"
	"database/sql"
	"fmt"
	"time"
)

// MetaVectorIdentity is the mem_meta key under which the corpus's declared
// vector identity ("model:dims") is stored. The active embedder is reconciled
// against this at startup so it cannot be silently switched by environment.
const MetaVectorIdentity = "vector_identity"

// MetaHostID is the mem_meta key holding this database's throughline host_id,
// a lowercase UUID created on first registration. A wiped database gets a new
// one; a copied database carries the old one along.
const MetaHostID = "host_id"

// GetMeta returns the value for a mem_meta key. ok is false when the key is
// absent (distinct from an empty-string value).
func (db *DB) GetMeta(key string) (value string, ok bool, err error) {
	err = db.QueryRow(`SELECT value FROM mem_meta WHERE key = ?`, key).Scan(&value)
	if err == sql.ErrNoRows {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("get meta %q: %w", key, err)
	}
	return value, true, nil
}

// SetMeta inserts or replaces a mem_meta key/value.
func (db *DB) SetMeta(key, value string) error {
	now := time.Now().UnixMilli()
	_, err := db.Exec(`
		INSERT INTO mem_meta (key, value, updated_at)
		VALUES (?, ?, ?)
		ON CONFLICT(key) DO UPDATE SET value = ?, updated_at = ?
	`, key, value, now, value, now)
	if err != nil {
		return fmt.Errorf("set meta %q: %w", key, err)
	}
	return nil
}

// HostID returns this database's throughline host_id, creating it on first
// call. Concurrent first calls agree: the insert is a no-op when another
// caller got there first, and both read back the stored value.
func (db *DB) HostID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("generate host_id: %w", err)
	}
	b[6] = b[6]&0x0f | 0x40 // version 4
	b[8] = b[8]&0x3f | 0x80 // RFC 4122 variant
	candidate := fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])

	now := time.Now().UnixMilli()
	if _, err := db.Exec(`INSERT OR IGNORE INTO mem_meta (key, value, updated_at) VALUES (?, ?, ?)`,
		MetaHostID, candidate, now); err != nil {
		return "", fmt.Errorf("create host_id: %w", err)
	}
	id, _, err := db.GetMeta(MetaHostID)
	return id, err
}

// VectorIdentity returns the corpus's declared vector identity, or ok=false if
// none has been declared yet (a fresh or pre-identity corpus).
func (db *DB) VectorIdentity() (identity string, ok bool, err error) {
	return db.GetMeta(MetaVectorIdentity)
}

// SetVectorIdentity declares the corpus's vector identity.
func (db *DB) SetVectorIdentity(identity string) error {
	return db.SetMeta(MetaVectorIdentity, identity)
}

// VectorModelCount is one (model, dimensions) bucket of the stored corpus.
type VectorModelCount struct {
	Model      string
	Dimensions int
	Count      int
}

// VectorModelCounts returns stored vectors grouped by (model, dimensions). It
// reads only metadata columns (no embedding blobs), so it is cheap to call at
// startup for reconciliation. Callers canonicalize (model, dimensions) into a
// vector identity — kept out of the store layer because the canonicalization
// rules (e.g. corpus-derived embedders) live in the engine.
func (db *DB) VectorModelCounts() ([]VectorModelCount, error) {
	rows, err := db.Query(`SELECT model, dimensions, COUNT(*) FROM mem_vectors GROUP BY model, dimensions`)
	if err != nil {
		return nil, fmt.Errorf("vector model counts: %w", err)
	}
	defer rows.Close()

	var out []VectorModelCount
	for rows.Next() {
		var c VectorModelCount
		if err := rows.Scan(&c.Model, &c.Dimensions, &c.Count); err != nil {
			return nil, fmt.Errorf("scan vector model count: %w", err)
		}
		out = append(out, c)
	}
	return out, rows.Err()
}
