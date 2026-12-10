// Package golden holds one JSON fixture per throughline wire message, named
// after the message type (register_request.json, search_response.json, and so
// on). continuity's contract tests pin the encoders against them; a server
// replays them through its handlers so both sides agree on the same bytes.
package golden

import "embed"

// FS holds the fixtures at its root.
//
//go:embed *.json
var FS embed.FS
