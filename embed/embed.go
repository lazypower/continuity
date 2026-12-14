// Package embed turns text into vectors with continuity's pinned model2vec
// backend (potion-retrieval-32M). It is public so other modules embed with the
// same model and inference path continuity ships, rather than a copy of it.
//
// The package knows nothing about where continuity keeps its data: callers
// choose the model directory, call EnsureModel2VecFiles when a one-time
// download is acceptable, and load with LoadModel2VecEmbedder.
package embed

import (
	"context"
	"math"
)

// Embedder generates vector embeddings for text.
type Embedder interface {
	Embed(ctx context.Context, text string) ([]float64, error)
	Model() string
	Dimensions() int
}

// normalize performs in-place L2 normalization.
func normalize(vec []float64) {
	var sum float64
	for _, v := range vec {
		sum += v * v
	}
	if sum == 0 {
		return
	}
	norm := math.Sqrt(sum)
	for i := range vec {
		vec[i] /= norm
	}
}
