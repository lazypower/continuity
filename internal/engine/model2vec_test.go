package engine

import (
	"os"
	"testing"

	"github.com/lazypower/continuity/embed"
)

// model2vecIdentityStub reports the same Model() and Dimensions() as the real
// embed.Model2VecEmbedder, so identity and threshold wiring is tested without
// the model files.
var model2vecIdentityStub = stubEmbedder{model: "model2vec:" + embed.Model2VecModelName, dims: 512}

// TestModel2VecEmbedderIdentity pins the identity string that binds stored
// vectors to the model2vec backend.
func TestModel2VecEmbedderIdentity(t *testing.T) {
	if got, want := EmbedderIdentity(model2vecIdentityStub), "model2vec:potion-retrieval-32M:512"; got != want {
		t.Errorf("EmbedderIdentity() = %q, want %q", got, want)
	}
}

// TestModel2VecMatchThreshold pins that model2vec is treated as semantic
// (defaultSimilarityThreshold), not lexical — MatchThreshold only
// special-cases Model()=="hashtf".
func TestModel2VecMatchThreshold(t *testing.T) {
	if got := MatchThreshold(model2vecIdentityStub); got != defaultSimilarityThreshold {
		t.Errorf("MatchThreshold(model2vec) = %f, want defaultSimilarityThreshold %f", got, defaultSimilarityThreshold)
	}
}

// fileExists reports whether path is a non-empty regular file; tests use it to
// skip when the model files have not been downloaded.
func fileExists(path string) bool {
	info, err := os.Stat(path)
	return err == nil && !info.IsDir() && info.Size() > 0
}
