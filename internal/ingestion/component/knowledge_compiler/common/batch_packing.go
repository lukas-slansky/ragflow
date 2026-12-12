package common

// PackBatches groups chunks into LLM-context-window-sized batches using greedy
// bin-packing by token budget. It mirrors split_chunks / build_chunk_batches
// a single chunk is NEVER split, even when it exceeds maxTokens — in that case it
// is placed alone in its own batch. Returns nil when there are no chunks.
func PackBatches(chunks []Chunk, maxTokens int, tok Tokenizer) [][]Chunk {
	batches, _ := packBatches(chunks, maxTokens, tok, false)
	return batches
}

// PackBatchesWithTokenCounts also returns the source token count of each batch
// using the same measurements that decided its boundaries.
func PackBatchesWithTokenCounts(chunks []Chunk, maxTokens int, tok Tokenizer) ([][]Chunk, []int) {
	return packBatches(chunks, maxTokens, tok, true)
}

func packBatches(chunks []Chunk, maxTokens int, tok Tokenizer, count bool) ([][]Chunk, []int) {
	if len(chunks) == 0 {
		return nil, nil
	}
	if maxTokens <= 0 {
		var counts []int
		if count {
			total := 0
			for _, chunk := range chunks {
				total += chunkTokenCount(chunk, tok)
			}
			counts = []int{total}
		}
		return [][]Chunk{chunks}, counts
	}
	var batches [][]Chunk
	var counts []int
	var cur []Chunk
	curTokens := 0

	flush := func() {
		if len(cur) > 0 {
			batches = append(batches, cur)
			if count {
				counts = append(counts, curTokens)
			}
			cur = nil
			curTokens = 0
		}
	}

	for _, c := range chunks {
		t := chunkTokenCount(c, tok)
		if t > maxTokens {
			// Oversized chunk: emit current batch, then the chunk alone.
			flush()
			batches = append(batches, []Chunk{c})
			if count {
				counts = append(counts, t)
			}
			continue
		}
		if curTokens+t > maxTokens && len(cur) > 0 {
			flush()
		}
		cur = append(cur, c)
		curTokens += t
	}
	flush()
	return batches, counts
}

func chunkTokenCount(chunk Chunk, tok Tokenizer) int {
	text := chunk.Text
	if text == "" {
		text = chunk.Content
	}
	return numTokens(tok, text)
}
