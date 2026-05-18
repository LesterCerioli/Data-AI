package analyzer

import (
	"context"
	"fmt"
	"math"
	"sort"
	"sync"
	"time"
)

type InsightType string

const (
	PatternInsight     InsightType = "pattern"
	AnomalyInsight     InsightType = "anomaly"
	CorrelationInsight InsightType = "correlation"
	TrendInsight       InsightType = "trend"
	QualityInsight     InsightType = "data_quality"
)

type Insight struct {
	Type        InsightType
	Table       string
	Column      string
	Description string
	Confidence  float64
	Metadata    map[string]interface{}
	Timestamp   time.Time
}

type InsightAnalyzer struct {
	knowledgeBase *RAGKnowledgeBase
	decisionTree  *DecisionTreeAgent
}

func NewInsightAnalyzer() *InsightAnalyzer {
	return &InsightAnalyzer{
		knowledgeBase: NewRAGKnowledgeBase(),
		decisionTree:  NewDecisionTreeAgent(),
	}
}

func (ia *InsightAnalyzer) GenerateInsights(ctx context.Context, tables []detector.TableInfo) <-chan Insight {
	insights := make(chan Insight, 100)

	go func() {
		defer close(insights)

		var wg sync.WaitGroup
		semaphore := make(chan struct{}, 10) // Limit concurrent analysis

		for _, table := range tables {
			wg.Add(1)
			go func(t detector.TableInfo) {
				defer wg.Done()
				semaphore <- struct{}{}
				defer func() { <-semaphore }()

				ia.analyzeTableForInsights(ctx, t, insights)
			}(table)
		}

		wg.Wait()
	}()

	return insights
}

func (ia *InsightAnalyzer) analyzeTableForInsights(ctx context.Context, table detector.TableInfo, insights chan<- Insight) {
	// Decision tree to determine analysis strategy
	analysisPlan := ia.decisionTree.DecideAnalysisPlan(table)

	for _, col := range table.Columns {
		switch analysisPlan[col.Name] {
		case "numerical":
			ia.analyzeNumericalColumn(table, col, insights)
		case "categorical":
			ia.analyzeCategoricalColumn(table, col, insights)
		case "temporal":
			ia.analyzeTemporalColumn(table, col, insights)
		}
	}

	ia.detectRelationships(table, insights)
	ia.checkDataQuality(table, insights)
}

func (ia *InsightAnalyzer) analyzeNumericalColumn(table detector.TableInfo, col detector.ColumnInfo, insights chan<- Insight) {
	uniqueness := float64(col.DistinctCount) / float64(table.RowCount)
	nullRatio := float64(col.NullCount) / float64(table.RowCount)

	// Detect if column is a candidate key
	if uniqueness > 0.95 && col.DistinctCount > 100 {
		insights <- Insight{
			Type:   PatternInsight,
			Table:  table.Name,
			Column: col.Name,
			Description: fmt.Sprintf("Column '%s' has %.1f%% unique values, suggesting it could be a candidate key",
				col.Name, uniqueness*100),
			Confidence: uniqueness,
			Metadata: map[string]interface{}{
				"uniqueness":     uniqueness,
				"distinct_count": col.DistinctCount,
			},
			Timestamp: time.Now(),
		}
	}

	// Detect high null ratio
	if nullRatio > 0.3 {
		insights <- Insight{
			Type:   QualityInsight,
			Table:  table.Name,
			Column: col.Name,
			Description: fmt.Sprintf("Column '%s' has %.1f%% null values, indicating potential data quality issues",
				col.Name, nullRatio*100),
			Confidence: 0.8,
			Metadata: map[string]interface{}{
				"null_ratio": nullRatio,
				"null_count": col.NullCount,
			},
			Timestamp: time.Now(),
		}
	}

	// Detect numerical patterns
	if col.MinValue != nil && col.MaxValue != nil {
		minFloat, maxFloat := toFloat64(col.MinValue), toFloat64(col.MaxValue)
		range_val := maxFloat - minFloat

		if range_val > 0 && (maxFloat/minFloat > 1000 || minFloat == 0) {
			insights <- Insight{
				Type:   PatternInsight,
				Table:  table.Name,
				Column: col.Name,
				Description: fmt.Sprintf("Column '%s' spans %d orders of magnitude (%.2f to %.2f)",
					col.Name, int(math.Log10(range_val)), minFloat, maxFloat),
				Confidence: 0.7,
				Metadata: map[string]interface{}{
					"min":   minFloat,
					"max":   maxFloat,
					"range": range_val,
				},
				Timestamp: time.Now(),
			}
		}
	}
}

func (ia *InsightAnalyzer) detectRelationships(table detector.TableInfo, insights chan<- Insight) {
	// Detect potential foreign key relationships
	for _, fk := range table.ForeignKeys {
		insights <- Insight{
			Type:   PatternInsight,
			Table:  table.Name,
			Column: fk.ColumnName,
			Description: fmt.Sprintf("Foreign key relationship detected: %s.%s references %s.%s",
				table.Name, fk.ColumnName, fk.ReferencedTable, fk.ReferencedColumn),
			Confidence: 1.0,
			Metadata: map[string]interface{}{
				"referenced_table":  fk.ReferencedTable,
				"referenced_column": fk.ReferencedColumn,
			},
			Timestamp: time.Now(),
		}
	}
}

// RAG Knowledge Base
type RAGKnowledgeBase struct {
	patterns map[string][]InsightPattern
	mu       sync.RWMutex
}

type InsightPattern struct {
	Pattern     string
	Description string
	Confidence  float64
	Examples    []string
}

func NewRAGKnowledgeBase() *RAGKnowledgeBase {
	kb := &RAGKnowledgeBase{
		patterns: make(map[string][]InsightPattern),
	}
	kb.initializePatterns()
	return kb
}

func (kb *RAGKnowledgeBase) initializePatterns() {
	// Preload known patterns from previous analyses
	kb.patterns["numerical"] = []InsightPattern{
		{Pattern: "high_variance", Description: "Column shows high variance, indicating diverse values", Confidence: 0.7},
		{Pattern: "normal_distribution", Description: "Values appear normally distributed", Confidence: 0.8},
		{Pattern: "skewed", Description: "Data is skewed, may need transformation", Confidence: 0.75},
	}

	kb.patterns["temporal"] = []InsightPattern{
		{Pattern: "seasonal", Description: "Time-based patterns detected, showing seasonality", Confidence: 0.85},
		{Pattern: "trending", Description: "Clear upward/downward trend detected", Confidence: 0.9},
		{Pattern: "sporadic", Description: "Irregular time gaps in data", Confidence: 0.65},
	}
}

func (kb *RAGKnowledgeBase) RetrieveSimilarPatterns(columnType string, metrics map[string]float64) []InsightPattern {
	kb.mu.RLock()
	defer kb.mu.RUnlock()

	patterns, exists := kb.patterns[columnType]
	if !exists {
		return []InsightPattern{}
	}

	// Simple similarity scoring
	scored := make([]struct {
		pattern InsightPattern
		score   float64
	}, len(patterns))

	for i, p := range patterns {
		score := 0.5 // base score
		// Add custom scoring logic based on metrics
		if p.Confidence > 0.8 {
			score += 0.3
		}
		scored[i] = struct {
			pattern InsightPattern
			score   float64
		}{p, score}
	}

	sort.Slice(scored, func(i, j int) bool {
		return scored[i].score > scored[j].score
	})

	result := make([]InsightPattern, min(3, len(scored)))
	for i := 0; i < len(result); i++ {
		result[i] = scored[i].pattern
	}

	return result
}

// Decision Tree Agent
type DecisionTreeAgent struct {
	rules map[string][]DecisionRule
}

type DecisionRule struct {
	Condition func(detector.TableInfo, detector.ColumnInfo) bool
	Action    string
	Priority  int
}

func NewDecisionTreeAgent() *DecisionTreeAgent {
	agent := &DecisionTreeAgent{
		rules: make(map[string][]DecisionRule),
	}
	agent.initializeRules()
	return agent
}

func (dta *DecisionTreeAgent) initializeRules() {
	dta.rules["numerical"] = []DecisionRule{
		{
			Condition: func(table detector.TableInfo, col detector.ColumnInfo) bool {
				return float64(col.DistinctCount)/float64(table.RowCount) > 0.95
			},
			Action:   "key_candidate",
			Priority: 1,
		},
		{
			Condition: func(table detector.TableInfo, col detector.ColumnInfo) bool {
				return float64(col.NullCount)/float64(table.RowCount) > 0.3
			},
			Action:   "quality_check",
			Priority: 2,
		},
	}
}

func (dta *DecisionTreeAgent) DecideAnalysisPlan(table detector.TableInfo) map[string]string {
	plan := make(map[string]string)

	for _, col := range table.Columns {
		colType := detectColumnType(col.DataType)

		rules, exists := dta.rules[colType]
		if !exists {
			plan[col.Name] = "basic"
			continue
		}

		// Apply highest priority rule that matches
		for _, rule := range rules {
			if rule.Condition(table, col) {
				plan[col.Name] = rule.Action
				break
			}
		}

		if plan[col.Name] == "" {
			plan[col.Name] = "standard"
		}
	}

	return plan
}
