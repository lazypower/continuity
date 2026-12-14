package throughline

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
)

// Encode validates m and writes it as one line of JSON. HTML characters are
// not escaped, since memory text is full of them.
func Encode(w io.Writer, m Message) error {
	if err := m.Validate(); err != nil {
		return fmt.Errorf("encode %T: %w", m, err)
	}
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	return enc.Encode(m)
}

// Decode reads exactly one JSON value into m, which must be a pointer, and
// validates it. Unknown fields are ignored so either side can add one without
// breaking the other; trailing data is an error. Callers bound r themselves,
// for example with http.MaxBytesReader and the Max*Bytes limits.
func Decode(r io.Reader, m Message) error {
	dec := json.NewDecoder(r)
	if err := dec.Decode(m); err != nil {
		return fmt.Errorf("decode %T: %w", m, err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return fmt.Errorf("decode %T: trailing data after JSON value", m)
	}
	if err := m.Validate(); err != nil {
		return fmt.Errorf("decode %T: %w", m, err)
	}
	return nil
}
