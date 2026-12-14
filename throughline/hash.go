package throughline

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"hash"
)

// ContentHash is the manifest hash of a memory: SHA-256 over its category,
// L0, L1, L2, and source session, each prefixed with its length as a 64-bit
// big-endian integer so no two field splits produce the same input. The URI
// is the manifest key, not part of the hash, and updated_at is excluded so a
// touch without a content change sends nothing. The result is lowercase hex.
func (m Memory) ContentHash() string {
	h := sha256.New()
	for _, field := range []string{m.Category, m.L0, m.L1, m.L2, m.SourceSession} {
		writeField(h, field)
	}
	return hex.EncodeToString(h.Sum(nil))
}

func writeField(h hash.Hash, s string) {
	var n [8]byte
	binary.BigEndian.PutUint64(n[:], uint64(len(s)))
	h.Write(n[:])
	h.Write([]byte(s))
}
