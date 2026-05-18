package nlp

import (
	"fmt"
	"strings"
	"sync"
)

type NaturalLanguageService struct {
	templates map[InsightType]string
	mu        sync.RWMutex
}

type InsightType string

const (
	SummaryType        InsightType = "summary"
	PatternType        InsightType = "pattern"
	AnomalyType        InsightType = "anomaly"
	RecommendationType InsightType = "recommendation"
)

func NewNaturalLanguageService() *NaturalLanguageService {
	nls := &NaturalLanguageService{
		templates: make(map[InsightType]string),
	}
	nls.initializeTemplates()
	return nls
}

func (nls *NaturalLanguageService) initializeTemplates() {
	nls.templates[PatternType] = "We discovered that {column} in {table} shows {pattern}. This suggests {implication}."
	nls.templates[AnomalyType] = "⚠️ Anomaly detected in {table}.{column}: {anomaly_description}. This affects {percentage} of records."
	nls.templates[RecommendationType] = "💡 Recommendation for {table}: {recommendation} based on {reasoning}."
	nls.templates[SummaryType] = "Table '{table}' contains {row_count} rows and {column_count} columns. Key insights: {key_insights}"
}

func (nls *NaturalLanguageService) GenerateDescription(insight interface{}) string {
	nls.mu.RLock()
	defer nls.mu.RUnlock()

	switch v := insight.(type) {
	case PatternInsight:
		template := nls.templates[PatternType]
		return nls.applyTemplate(template, map[string]string{
			"{column}":      v.Column,
			"{table}":       v.Table,
			"{pattern}":     v.Description,
			"{implication}": v.Implication,
		})
	case AnomalyInsight:
		template := nls.templates[AnomalyType]
		return nls.applyTemplate(template, map[string]string{
			"{table}":               v.Table,
			"{column}":              v.Column,
			"{anomaly_description}": v.Description,
			"{percentage}":          fmt.Sprintf("%.1f%%", v.AffectedPercentage),
		})
	default:
		return fmt.Sprintf("%+v", insight)
	}
}

func (nls *NaturalLanguageService) applyTemplate(template string, params map[string]string) string {
	result := template
	for key, value := range params {
		result = strings.ReplaceAll(result, key, value)
	}
	return result
}

func (nls *NaturalLanguageService) GenerateExecutiveSummary(insights []Insight) string {
	var builder strings.Builder

	builder.WriteString("📊 **Database Analysis Report**\n\n")

	grouped := make(map[InsightType][]Insight)
	for _, insight := range insights {
		grouped[insight.Type] = append(grouped[insight.Type], insight)
	}

	if summary, ok := grouped[SummaryType]; ok && len(summary) > 0 {
		builder.WriteString("## Overview\n")
		for _, s := range summary {
			builder.WriteString(fmt.Sprintf("- %s\n", s.Description))
		}
		builder.WriteString("\n")
	}

	if patterns, ok := grouped[PatternType]; ok && len(patterns) > 0 {
		builder.WriteString("## Key Patterns Discovered\n")
		for _, p := range patterns {
			builder.WriteString(fmt.Sprintf("✓ %s\n", p.Description))
		}
		builder.WriteString("\n")
	}

	if recs, ok := grouped[RecommendationType]; ok && len(recs) > 0 {
		builder.WriteString("## Recommendations\n")
		for _, r := range recs {
			builder.WriteString(fmt.Sprintf("💡 %s\n", r.Description))
		}
	}

	return builder.String()
}
