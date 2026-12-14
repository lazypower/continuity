package engine

import (
	"fmt"
	"os"
	"path/filepath"

	"github.com/lazypower/continuity/embed"
)

// DefaultModel2VecDir returns ~/.continuity/models/<model-name>/, the default
// on-disk location for downloaded model2vec artifacts.
func DefaultModel2VecDir() (string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("resolve home directory: %w", err)
	}
	return filepath.Join(home, ".continuity", "models", embed.Model2VecModelName), nil
}

// NewModel2VecEmbedder ensures the model files are present (downloading on
// first use) at DefaultModel2VecDir(), then loads them. This is the entry
// point CLI wiring calls for CONTINUITY_EMBEDDER=model2vec.
func NewModel2VecEmbedder() (*embed.Model2VecEmbedder, error) {
	dir, err := DefaultModel2VecDir()
	if err != nil {
		return nil, err
	}
	if err := embed.EnsureModel2VecFiles(dir); err != nil {
		return nil, fmt.Errorf("ensure model2vec files: %w", err)
	}
	return embed.LoadModel2VecEmbedder(dir)
}
