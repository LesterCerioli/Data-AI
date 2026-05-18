package rag

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"fmt"
	"math"
	"sort"
	"strings"
	"sync"
	"time"
)

// Tipos básicos
type TimeRange struct {
	Start time.Time
	End   time.Time
}

type TableProfile struct {
	Name           string
	RowCount       int64
	ColumnProfiles []ColumnProfile
	Description    string
}

type ColumnProfile struct {
	Name                string
	DataType            string
	InferredType        int
	DistinctCount       int64
	NullCount           int64
	UniqueRatio         float64
	NullRatio           float64
	MinValue            interface{}
	MaxValue            interface{}
	Mean                float64
	StdDev              float64
	QualityScore        float64
	CardinalityType     int
	SemanticType        int
	PatternDistribution map[string]int
	Anomalies           []DataAnomaly
}

type DataAnomaly struct {
	Type        string
	Value       interface{}
	Severity    float64
	Description string
}

type Pattern struct {
	Value     string
	Frequency float64
	Examples  []string
}

type QueryContext struct {
	Tables      []string
	Columns     []string
	Patterns    []string
	TimeRange   *TimeRange
	UserIntent  string
	Constraints map[string]interface{}
}

type RetrievedChunk struct {
	Content  interface{}
	Score    float64
	Source   string
	Metadata map[string]interface{}
}

type Insight struct {
	ID                 string
	Type               string
	Description        string
	Confidence         float64
	SupportingEvidence []Evidence
	GeneratedAt        time.Time
	ExpiresAt          *time.Time
}

type Evidence struct {
	Source   string
	Data     interface{}
	Strength float64
}

type KnowledgeNode struct {
	ID         string
	Type       int
	Content    interface{}
	Embedding  []float64
	Metadata   map[string]interface{}
	Timestamp  time.Time
	Importance float64
}

type Relationship struct {
	From     string
	To       string
	Type     string
	Strength float64
	Evidence []string
}

type AnalysisEpisode struct {
	ID        string
	Timestamp time.Time
	Context   map[string]interface{}
	Actions   []Action
	Outcomes  []Outcome
	Reward    float64
	Lessons   []string
}

type Action struct {
	Type       string
	Parameters map[string]interface{}
	Result     interface{}
}

type Outcome struct {
	Success    bool
	Insight    *Insight
	Confidence float64
}

type CacheEntry struct {
	Query     string
	Results   []*Insight
	CreatedAt time.Time
	Hits      int
}

const (
	NodeTable = iota
	NodeColumn
	NodePattern
	NodeInsight
	NodeRelationship
	NodeAnomaly
	NodeRecommendation
	NodeQueryPattern
)

const (
	TypeNumericContinuous = iota
	TypeNumericDiscrete
	TypeTemporal
	TypeText
	TypeBoolean
)

const (
	CardUnique = iota
	CardHigh
	CardMedium
	CardLow
	CardConstant
)

type AdvancedRAGSystem struct {
	vectorStore    *VectorStore
	knowledgeGraph *KnowledgeGraph
	episodicMemory *EpisodicMemory
	semanticCache  *SemanticCache
	embeddingModel *FastEmbeddingModel
	retriever      *MultiStageRetriever
	reRanker       *CrossEncoder
	mu             sync.RWMutex
}

type VectorStore struct {
	embeddings map[string][]float64
	metadata   map[string]map[string]interface{}
	dimension  int
	mu         sync.RWMutex
}

type KnowledgeGraph struct {
	nodes         map[string]*KnowledgeNode
	relationships map[string][]*Relationship
	mu            sync.RWMutex
}

type EpisodicMemory struct {
	episodes     []*AnalysisEpisode
	importance   map[string]float64
	replayBuffer *ReplayBuffer
	mu           sync.RWMutex
}

type ReplayBuffer struct {
	buffer  []*AnalysisEpisode
	maxSize int
	mu      sync.RWMutex
}

type SemanticCache struct {
	cache map[string]*CacheEntry
	ttl   time.Duration
	mu    sync.RWMutex
}

type FastEmbeddingModel struct {
	ngramSize int
	dimension int
}

type MultiStageRetriever struct {
	stages  []RetrievalStage
	weights []float64
}

type RetrievalStage struct {
	Type     string
	Function func(context.Context, *QueryContext) ([]*RetrievedChunk, error)
	Weight   float64
}

type CrossEncoder struct {
	model map[string]float64
}

func NewAdvancedRAGSystem() *AdvancedRAGSystem {
	return &AdvancedRAGSystem{
		vectorStore:    NewVectorStore(),
		knowledgeGraph: NewKnowledgeGraph(),
		episodicMemory: NewEpisodicMemory(),
		semanticCache:  NewSemanticCache(),
		embeddingModel: NewFastEmbeddingModel(),
		retriever:      NewMultiStageRetriever(),
		reRanker:       NewCrossEncoder(),
	}
}

func NewVectorStore() *VectorStore {
	return &VectorStore{
		embeddings: make(map[string][]float64),
		metadata:   make(map[string]map[string]interface{}),
		dimension:  384,
	}
}

func NewKnowledgeGraph() *KnowledgeGraph {
	return &KnowledgeGraph{
		nodes:         make(map[string]*KnowledgeNode),
		relationships: make(map[string][]*Relationship),
	}
}

func NewEpisodicMemory() *EpisodicMemory {
	return &EpisodicMemory{
		episodes:     make([]*AnalysisEpisode, 0),
		importance:   make(map[string]float64),
		replayBuffer: NewReplayBuffer(1000),
	}
}

func NewReplayBuffer(maxSize int) *ReplayBuffer {
	return &ReplayBuffer{
		buffer:  make([]*AnalysisEpisode, 0),
		maxSize: maxSize,
	}
}

func NewSemanticCache() *SemanticCache {
	return &SemanticCache{
		cache: make(map[string]*CacheEntry),
		ttl:   1 * time.Hour,
	}
}

func NewFastEmbeddingModel() *FastEmbeddingModel {
	return &FastEmbeddingModel{
		ngramSize: 3,
		dimension: 384,
	}
}

func NewMultiStageRetriever() *MultiStageRetriever {
	retriever := &MultiStageRetriever{
		stages:  make([]RetrievalStage, 0),
		weights: make([]float64, 0),
	}

	retriever.stages = append(retriever.stages, RetrievalStage{
		Type:     "vector",
		Function: vectorSearch,
		Weight:   0.4,
	})

	retriever.stages = append(retriever.stages, RetrievalStage{
		Type:     "graph",
		Function: graphTraversal,
		Weight:   0.3,
	})

	retriever.stages = append(retriever.stages, RetrievalStage{
		Type:     "episodic",
		Function: episodicRetrieval,
		Weight:   0.2,
	})

	retriever.stages = append(retriever.stages, RetrievalStage{
		Type:     "cache",
		Function: cacheLookup,
		Weight:   0.1,
	})

	return retriever
}

func NewCrossEncoder() *CrossEncoder {
	return &CrossEncoder{
		model: make(map[string]float64),
	}
}

func (rags *AdvancedRAGSystem) IndexTableProfile(ctx context.Context, profile *TableProfile) error {
	tableNode := &KnowledgeNode{
		ID:         fmt.Sprintf("table:%s", profile.Name),
		Type:       NodeTable,
		Content:    profile,
		Timestamp:  time.Now(),
		Importance: 1.0,
	}

	embedding, err := rags.embeddingModel.Encode(profile.Name + " " + profile.Description)
	if err != nil {
		return err
	}
	tableNode.Embedding = embedding

	rags.knowledgeGraph.AddNode(tableNode)

	for _, col := range profile.ColumnProfiles {
		colNode := &KnowledgeNode{
			ID:         fmt.Sprintf("column:%s.%s", profile.Name, col.Name),
			Type:       NodeColumn,
			Content:    col,
			Timestamp:  time.Now(),
			Importance: col.QualityScore,
		}

		colEmbedding, _ := rags.embeddingModel.Encode(col.Name + " " + col.DataType)
		colNode.Embedding = colEmbedding

		rags.knowledgeGraph.AddNode(colNode)

		rags.knowledgeGraph.AddRelationship(&Relationship{
			From:     tableNode.ID,
			To:       colNode.ID,
			Type:     "contains",
			Strength: 1.0,
		})

		for pattern, count := range col.PatternDistribution {
			patternNode := &KnowledgeNode{
				ID:         fmt.Sprintf("pattern:%s.%s.%s", profile.Name, col.Name, pattern),
				Type:       NodePattern,
				Content:    pattern,
				Timestamp:  time.Now(),
				Importance: float64(count) / float64(profile.RowCount),
			}

			rags.knowledgeGraph.AddNode(patternNode)
			rags.knowledgeGraph.AddRelationship(&Relationship{
				From:     colNode.ID,
				To:       patternNode.ID,
				Type:     "exhibits",
				Strength: patternNode.Importance,
			})
		}

		rags.vectorStore.Store(colNode.ID, colEmbedding, map[string]interface{}{
			"table":       profile.Name,
			"quality":     col.QualityScore,
			"cardinality": col.CardinalityType,
		})
	}

	return nil
}

func (rags *AdvancedRAGSystem) RetrieveRelevantContext(ctx context.Context, query *QueryContext) ([]*RetrievedChunk, error) {
	allResults := make([]*RetrievedChunk, 0)

	for _, stage := range rags.retriever.stages {
		results, err := stage.Function(ctx, query)
		if err != nil {
			continue
		}

		for _, result := range results {
			result.Score *= stage.Weight
		}

		allResults = append(allResults, results...)
	}

	merged := rags.mergeResults(allResults)
	reRanked := rags.reRanker.Rerank(ctx, query, merged)

	sort.Slice(reRanked, func(i, j int) bool {
		return reRanked[i].Score > reRanked[j].Score
	})

	k := 10
	if len(reRanked) < k {
		k = len(reRanked)
	}

	return reRanked[:k], nil
}

func (rags *AdvancedRAGSystem) mergeResults(results []*RetrievedChunk) []*RetrievedChunk {
	merged := make(map[string]*RetrievedChunk)

	for _, result := range results {
		key := fmt.Sprintf("%v", result.Content)
		if existing, exists := merged[key]; exists {
			existing.Score = math.Max(existing.Score, result.Score)
		} else {
			merged[key] = result
		}
	}

	result := make([]*RetrievedChunk, 0, len(merged))
	for _, v := range merged {
		result = append(result, v)
	}

	return result
}

func (rags *AdvancedRAGSystem) GenerateInsights(ctx context.Context, query *QueryContext) ([]*Insight, error) {
	context, err := rags.RetrieveRelevantContext(ctx, query)
	if err != nil {
		return nil, err
	}

	similarEpisodes := rags.episodicMemory.RetrieveSimilar(query, 5)

	insights := make([]*Insight, 0)

	for _, chunk := range context {
		insight := rags.deriveInsight(chunk, similarEpisodes)
		if insight != nil && insight.Confidence > 0.6 {
			insights = append(insights, insight)
		}
	}

	metaInsights := rags.generateMetaInsights(insights)
	insights = append(insights, metaInsights...)

	episode := &AnalysisEpisode{
		ID:        generateID(),
		Timestamp: time.Now(),
		Context: map[string]interface{}{
			"query":   query,
			"results": insights,
		},
		Actions:  []Action{},
		Outcomes: []Outcome{},
		Reward:   0,
		Lessons:  []string{},
	}

	rags.episodicMemory.Store(episode)

	return insights, nil
}

func (rags *AdvancedRAGSystem) deriveInsight(chunk *RetrievedChunk, episodes []*AnalysisEpisode) *Insight {
	var insight *Insight

	switch content := chunk.Content.(type) {
	case ColumnProfile:
		col := content

		if col.CardinalityType == CardUnique && col.NullRatio < 0.01 {
			insight = &Insight{
				ID:   generateID(),
				Type: "key_candidate",
				Description: fmt.Sprintf("Column '%s' has %.1f%% unique values with only %.1f%% nulls, making it a strong candidate for primary key",
					col.Name, col.UniqueRatio*100, col.NullRatio*100),
				Confidence: col.UniqueRatio * (1 - col.NullRatio),
				SupportingEvidence: []Evidence{
					{Source: chunk.Source, Strength: 0.9},
				},
				GeneratedAt: time.Now(),
			}
		}

		if col.InferredType == TypeTemporal && col.MaxValue != nil {
			if maxTime, ok := col.MaxValue.(time.Time); ok {
				daysSince := time.Since(maxTime).Hours() / 24
				if daysSince < 7 {
					insight = &Insight{
						ID:   generateID(),
						Type: "fresh_data",
						Description: fmt.Sprintf("Column '%s' contains very recent data (last update %.0f days ago)",
							col.Name, daysSince),
						Confidence: 0.9,
						SupportingEvidence: []Evidence{
							{Source: chunk.Source, Strength: 1.0},
						},
						GeneratedAt: time.Now(),
					}
				}
			}
		}

		if len(col.Anomalies) > 0 {
			insight = &Insight{
				ID:          generateID(),
				Type:        "data_anomaly",
				Description: fmt.Sprintf("Column '%s' has %d data quality anomalies", col.Name, len(col.Anomalies)),
				Confidence:  0.7,
				SupportingEvidence: []Evidence{
					{Source: chunk.Source, Strength: 0.8},
				},
				GeneratedAt: time.Now(),
			}
		}

	case Pattern:
		pattern := content
		insight = &Insight{
			ID:   generateID(),
			Type: "pattern_discovery",
			Description: fmt.Sprintf("Detected common pattern: %s appears in %.1f%% of records",
				pattern.Value, pattern.Frequency*100),
			Confidence: pattern.Frequency,
			SupportingEvidence: []Evidence{
				{Source: chunk.Source, Strength: pattern.Frequency},
			},
			GeneratedAt: time.Now(),
		}
	}

	for _, episode := range episodes {
		for _, lesson := range episode.Lessons {
			if insight != nil && strings.Contains(lesson, insight.Type) {
				insight.Confidence += 0.1
				insight.SupportingEvidence = append(insight.SupportingEvidence, Evidence{
					Source:   episode.ID,
					Strength: 0.5,
				})
			}
		}
	}

	if insight != nil && insight.Confidence > 1.0 {
		insight.Confidence = 1.0
	}

	return insight
}

func (rags *AdvancedRAGSystem) generateMetaInsights(insights []*Insight) []*Insight {
	metaInsights := make([]*Insight, 0)

	if len(insights) < 2 {
		return metaInsights
	}

	typeGroups := make(map[string][]*Insight)
	for _, insight := range insights {
		typeGroups[insight.Type] = append(typeGroups[insight.Type], insight)
	}

	for insightType, group := range typeGroups {
		if len(group) >= 3 {
			avgConfidence := 0.0
			for _, insight := range group {
				avgConfidence += insight.Confidence
			}
			avgConfidence /= float64(len(group))

			metaInsights = append(metaInsights, &Insight{
				ID:   generateID(),
				Type: "meta_pattern",
				Description: fmt.Sprintf("Strong recurring pattern detected: %d instances of '%s' insights found across dataset",
					len(group), insightType),
				Confidence: avgConfidence * 0.8,
				SupportingEvidence: []Evidence{
					{Source: "meta_analysis", Strength: avgConfidence},
				},
				GeneratedAt: time.Now(),
			})
		}
	}

	return metaInsights
}

func (vs *VectorStore) Store(id string, embedding []float64, metadata map[string]interface{}) {
	vs.mu.Lock()
	defer vs.mu.Unlock()
	vs.embeddings[id] = embedding
	vs.metadata[id] = metadata
}

func (vs *VectorStore) Search(query []float64, k int) []string {
	vs.mu.RLock()
	defer vs.mu.RUnlock()

	type scored struct {
		id    string
		score float64
	}

	scores := make([]scored, 0)
	for id, emb := range vs.embeddings {
		score := cosineSimilarity(query, emb)
		scores = append(scores, scored{id: id, score: score})
	}

	sort.Slice(scores, func(i, j int) bool {
		return scores[i].score > scores[j].score
	})

	if len(scores) > k {
		scores = scores[:k]
	}

	result := make([]string, len(scores))
	for i, s := range scores {
		result[i] = s.id
	}

	return result
}

func (kg *KnowledgeGraph) AddNode(node *KnowledgeNode) {
	kg.mu.Lock()
	defer kg.mu.Unlock()
	kg.nodes[node.ID] = node
}

func (kg *KnowledgeGraph) AddRelationship(rel *Relationship) {
	kg.mu.Lock()
	defer kg.mu.Unlock()
	kg.relationships[rel.From] = append(kg.relationships[rel.From], rel)
}

func (kg *KnowledgeGraph) GetNeighbors(nodeID string, depth int) []*KnowledgeNode {
	kg.mu.RLock()
	defer kg.mu.RUnlock()

	neighbors := make([]*KnowledgeNode, 0)
	visited := make(map[string]bool)
	queue := []string{nodeID}

	for i := 0; i < depth && len(queue) > 0; i++ {
		nextQueue := make([]string, 0)

		for _, current := range queue {
			if visited[current] {
				continue
			}
			visited[current] = true

			for _, rel := range kg.relationships[current] {
				if !visited[rel.To] {
					if node, exists := kg.nodes[rel.To]; exists {
						neighbors = append(neighbors, node)
					}
					nextQueue = append(nextQueue, rel.To)
				}
			}
		}

		queue = nextQueue
	}

	return neighbors
}

func (em *EpisodicMemory) Store(episode *AnalysisEpisode) {
	em.mu.Lock()
	defer em.mu.Unlock()

	em.episodes = append(em.episodes, episode)

	importance := 0.0
	for _, outcome := range episode.Outcomes {
		if outcome.Success {
			importance += outcome.Confidence
		}
	}
	if len(episode.Outcomes) > 0 {
		importance /= float64(len(episode.Outcomes))
	}

	em.importance[episode.ID] = importance
	em.replayBuffer.Add(episode)

	if len(em.episodes) > 10000 {
		em.prune()
	}
}

func (em *EpisodicMemory) RetrieveSimilar(query *QueryContext, k int) []*AnalysisEpisode {
	em.mu.RLock()
	defer em.mu.RUnlock()

	similar := make([]*AnalysisEpisode, 0)

	for _, episode := range em.episodes {
		similarity := em.calculateSimilarity(query, episode)
		if similarity > 0.5 {
			similar = append(similar, episode)
		}
	}

	sort.Slice(similar, func(i, j int) bool {
		return em.calculateSimilarity(query, similar[i]) > em.calculateSimilarity(query, similar[j])
	})

	if len(similar) > k {
		similar = similar[:k]
	}

	return similar
}

func (em *EpisodicMemory) calculateSimilarity(query *QueryContext, episode *AnalysisEpisode) float64 {
	similarity := 0.0

	if query.Tables != nil && len(query.Tables) > 0 {
		if episode.Context["tables"] != nil {
			episodeTables, ok := episode.Context["tables"].([]string)
			if ok {
				intersection := 0
				for _, qt := range query.Tables {
					for _, et := range episodeTables {
						if qt == et {
							intersection++
							break
						}
					}
				}
				if len(query.Tables)+len(episodeTables) > 0 {
					similarity += float64(intersection) / float64(len(query.Tables)+len(episodeTables))
				}
			}
		}
	}

	return similarity
}

func (em *EpisodicMemory) prune() {
	sort.Slice(em.episodes, func(i, j int) bool {
		return em.importance[em.episodes[i].ID] > em.importance[em.episodes[j].ID]
	})

	em.episodes = em.episodes[:5000]
}

func (rb *ReplayBuffer) Add(episode *AnalysisEpisode) {
	rb.mu.Lock()
	defer rb.mu.Unlock()

	if len(rb.buffer) >= rb.maxSize {
		rb.buffer = rb.buffer[1:]
	}

	rb.buffer = append(rb.buffer, episode)
}

func (sc *SemanticCache) Get(key string) ([]*Insight, bool) {
	sc.mu.RLock()
	defer sc.mu.RUnlock()

	entry, exists := sc.cache[key]
	if !exists {
		return nil, false
	}

	if time.Since(entry.CreatedAt) > sc.ttl {
		return nil, false
	}

	entry.Hits++
	return entry.Results, true
}

func (sc *SemanticCache) Set(key string, results []*Insight) {
	sc.mu.Lock()
	defer sc.mu.Unlock()

	sc.cache[key] = &CacheEntry{
		Query:     key,
		Results:   results,
		CreatedAt: time.Now(),
		Hits:      0,
	}
}

func (fem *FastEmbeddingModel) Encode(text string) ([]float64, error) {
	ngrams := make(map[string]int)
	textRunes := []rune(text)

	for i := 0; i <= len(textRunes)-fem.ngramSize; i++ {
		ngram := string(textRunes[i : i+fem.ngramSize])
		ngrams[ngram]++
	}

	embedding := make([]float64, fem.dimension)

	for ngram, count := range ngrams {
		hash := hashString(ngram)
		idx := hash % fem.dimension
		embedding[idx] += float64(count)
	}

	norm := 0.0
	for _, v := range embedding {
		norm += v * v
	}
	norm = math.Sqrt(norm)

	if norm > 0 {
		for i := range embedding {
			embedding[i] /= norm
		}
	}

	return embedding, nil
}

func (ce *CrossEncoder) Rerank(ctx context.Context, query *QueryContext, chunks []*RetrievedChunk) []*RetrievedChunk {
	for _, chunk := range chunks {
		score := chunk.Score

		if timestamp, ok := chunk.Metadata["timestamp"]; ok {
			if t, ok := timestamp.(time.Time); ok {
				daysOld := time.Since(t).Hours() / 24
				recencyBoost := math.Max(0, 1.0-daysOld/365)
				score += recencyBoost * 0.2
			}
		}

		if importance, ok := chunk.Metadata["importance"]; ok {
			if imp, ok := importance.(float64); ok {
				score += imp * 0.1
			}
		}

		chunk.Score = score
	}

	return chunks
}

func vectorSearch(ctx context.Context, query *QueryContext) ([]*RetrievedChunk, error) {
	return []*RetrievedChunk{}, nil
}

func graphTraversal(ctx context.Context, query *QueryContext) ([]*RetrievedChunk, error) {
	return []*RetrievedChunk{}, nil
}

func episodicRetrieval(ctx context.Context, query *QueryContext) ([]*RetrievedChunk, error) {
	return []*RetrievedChunk{}, nil
}

func cacheLookup(ctx context.Context, query *QueryContext) ([]*RetrievedChunk, error) {
	return []*RetrievedChunk{}, nil
}

func generateID() string {
	timestamp := time.Now().UnixNano()
	data := fmt.Sprintf("%d-%d", timestamp, time.Now().Unix())
	hash := md5.Sum([]byte(data))
	return hex.EncodeToString(hash[:])[:16]
}

func hashString(s string) int {
	hash := 0
	for _, ch := range s {
		hash = (hash*31 + int(ch)) % 1000000
	}
	return hash
}

func cosineSimilarity(a, b []float64) float64 {
	if len(a) != len(b) {
		return 0
	}

	dotProduct := 0.0
	normA := 0.0
	normB := 0.0

	for i := 0; i < len(a); i++ {
		dotProduct += a[i] * b[i]
		normA += a[i] * a[i]
		normB += b[i] * b[i]
	}

	if normA == 0 || normB == 0 {
		return 0
	}

	return dotProduct / (math.Sqrt(normA) * math.Sqrt(normB))
}
