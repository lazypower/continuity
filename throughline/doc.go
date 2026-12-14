// Package throughline is the wire contract between continuity and a
// throughline server: endpoint paths, body limits, request and response
// messages, the manifest hash, host-qualified URIs, and the codec both sides
// use. Neither side redefines anything here.
//
// Every request except GET /healthz carries "Authorization: Bearer <token>":
// the enrollment token for register, the host's API token for everything
// else. Write paths carry no host_id; the server derives it from the token.
package throughline

// Endpoint paths.
const (
	PathHealthz = "/healthz"

	// PathRegister takes a RegisterRequest and returns a RegisterResponse.
	PathRegister = "/v1/register"

	// PathManifest takes a Manifest and returns a ManifestResponse.
	PathManifest = "/v1/manifest"

	// PathMemories takes a PUT of a MemoryBatch holding the bodies a
	// ManifestResponse asked for.
	PathMemories = "/v1/memories"

	// PathMemory takes GET ?uri=<host-qualified uri> and returns a
	// RemoteMemory.
	PathMemory = "/v1/memory"

	// PathTranscriptManifest takes a TranscriptManifest and returns a
	// TranscriptManifestResponse.
	PathTranscriptManifest = "/v1/transcripts/manifest"

	// PathTranscripts is the prefix for PUT and GET of one transcript:
	// PathTranscripts + session_id. The body is the raw JSONL file.
	PathTranscripts = "/v1/transcripts/"

	// PathHosts takes GET and returns a HostsResponse listing every other
	// registered host; the caller is left out, as it is from search.
	PathHosts = "/v1/hosts"

	// PathSearch takes a SearchRequest and returns a SearchResponse.
	PathSearch = "/v1/search"
)

// Body limits. The server answers 413 above them; a client splits a memory
// batch to stay under MaxMemoryBatchBytes and skips a transcript larger than
// MaxTranscriptBytes.
const (
	MaxManifestBytes    = 8 << 20
	MaxMemoryBatchBytes = 16 << 20
	MaxTranscriptBytes  = 256 << 20
)
