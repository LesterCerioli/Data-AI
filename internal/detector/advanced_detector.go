package detector

import (
	"context"
	"database/sql"
	"fmt"
	"hash/fnv"
	"math"
	"regexp"
	"strings"
	"sync"
	"time"
)

// Tipos faltantes
type IndexProfile struct {
	Name      string
	Columns   []string
	IsUnique  bool
	IsPrimary bool
}

type ForeignKeyProfile struct {
	ColumnName       string
	ReferencedTable  string
	ReferencedColumn string
	Name             string
}

type PartitionInfo struct {
	Name       string
	Method     string
	Expression string
}

type DataAnomaly struct {
	Type        string
	Value       interface{}
	Severity    float64
	Description string
}

type AdvancedTableDetector struct {
	db                *sql.DB
	patternMatcher    *PatternMatcher
	profileCache      map[string]*TableProfile
	relationshipGraph *RelationshipGraph
	mu                sync.RWMutex
}

type TableProfile struct {
	Name           string
	Schema         string
	RowCount       int64
	ColumnProfiles []ColumnProfile
	PrimaryKeys    []string
	UniqueKeys     [][]string
	Indexes        []IndexProfile
	ForeignKeys    []ForeignKeyProfile
	Partitions     []PartitionInfo
	Stats          *TableStatistics
	DataProfile    *DataProfile
}

type ColumnProfile struct {
	Name          string
	DataType      string
	InferredType  InferredDataType
	NullCount     int64
	DistinctCount int64
	UniqueRatio   float64
	NullRatio     float64

	// Statistical measures
	MinValue  interface{}
	MaxValue  interface{}
	Mean      float64
	Median    float64
	StdDev    float64
	Variance  float64
	Skewness  float64
	Kurtosis  float64
	Quartiles [3]float64

	// Pattern analysis
	PatternDistribution map[string]int
	MostCommonPattern   string
	RegexPattern        string

	// Semantic analysis
	SemanticType  SemanticType
	Confidence    float64
	FormatPattern string

	// Cardinality analysis
	CardinalityType CardinalityType
	ValueFrequency  map[interface{}]int

	// Data quality
	QualityScore float64
	Anomalies    []DataAnomaly
}

type InferredDataType int

const (
	TypeUnknown InferredDataType = iota
	TypeNumericContinuous
	TypeNumericDiscrete
	TypeCategorical
	TypeOrdinal
	TypeTemporal
	TypeText
	TypeBoolean
	TypeJSON
	TypeArray
	TypeSpatial
	TypeBinary
	TypeEmail
	TypeURL
	TypePhone
	TypeCreditCard
	TypeUUID
	TypeIPAddress
	TypePostalCode
	TypeCoordinates
)

type SemanticType int

const (
	SemanticUnknown SemanticType = iota
	SemanticPersonName
	SemanticCompanyName
	SemanticProductCode
	SemanticCurrency
	SemanticPercentage
	SemanticAge
	SemanticGender
	SemanticCountry
	SemanticCity
	SemanticAddress
	SemanticDateOfBirth
	SemanticTransactionID
	SemanticStatus
	SemanticCategory
	SemanticScore
	SemanticRank
	SemanticIdentifier
	SemanticForeignKey
	SemanticPrimaryKey
)

type CardinalityType int

const (
	CardUnknown CardinalityType = iota
	CardUnique
	CardHigh
	CardMedium
	CardLow
	CardConstant
)

type TableStatistics struct {
	TotalRows         int64
	TotalColumns      int
	TotalNulls        int64
	TotalDuplicates   int64
	EstimatedSize     int64
	LastAnalyzed      time.Time
	FreshnessScore    float64
	CompletenessScore float64
	UniquenessScore   float64
}

type DataProfile struct {
	DensityMap        map[string]float64
	CorrelationMatrix map[string]map[string]float64
	ClusterGroups     []ClusterGroup
	Outliers          map[string][]Outlier
	TimeSeriesTrends  map[string]*TrendAnalysis
}

type ClusterGroup struct {
	ID          int
	Columns     []string
	Similarity  float64
	Description string
}

type Outlier struct {
	Value  interface{}
	RowID  interface{}
	Score  float64
	Method string
}

type TrendAnalysis struct {
	Direction   string
	Slope       float64
	Seasonality []float64
	Confidence  float64
	Forecast    []float64
}

func NewAdvancedTableDetector(db *sql.DB) *AdvancedTableDetector {
	return &AdvancedTableDetector{
		db:                db,
		patternMatcher:    NewPatternMatcher(),
		profileCache:      make(map[string]*TableProfile),
		relationshipGraph: NewRelationshipGraph(),
	}
}

func (atd *AdvancedTableDetector) DeepAnalyzeTable(ctx context.Context, tableName string) (*TableProfile, error) {
	atd.mu.Lock()
	defer atd.mu.Unlock()

	// Check cache
	if profile, exists := atd.profileCache[tableName]; exists && time.Since(profile.Stats.LastAnalyzed) < 1*time.Hour {
		return profile, nil
	}

	profile := &TableProfile{
		Name:           tableName,
		ColumnProfiles: []ColumnProfile{},
		Stats:          &TableStatistics{LastAnalyzed: time.Now()},
		DataProfile: &DataProfile{
			DensityMap:        make(map[string]float64),
			CorrelationMatrix: make(map[string]map[string]float64),
			Outliers:          make(map[string][]Outlier),
			TimeSeriesTrends:  make(map[string]*TrendAnalysis),
		},
	}

	// Get row count
	if err := atd.getRowCount(ctx, tableName, profile); err != nil {
		return nil, err
	}

	// Get column information
	if err := atd.getColumnInfo(ctx, tableName, profile); err != nil {
		return nil, err
	}

	// Deep analyze each column in parallel
	if err := atd.deepAnalyzeColumns(ctx, tableName, profile); err != nil {
		return nil, err
	}

	// Infer data types semantically
	atd.inferSemanticTypes(profile)

	// Detect relationships
	if err := atd.detectRelationships(ctx, tableName, profile); err != nil {
		return nil, err
	}

	// Calculate correlations
	atd.calculateCorrelations(profile)

	// Detect clusters
	atd.detectColumnClusters(profile)

	// Generate quality scores
	atd.calculateQualityScores(profile)

	// Cache profile
	atd.profileCache[tableName] = profile

	return profile, nil
}

func (atd *AdvancedTableDetector) getRowCount(ctx context.Context, tableName string, profile *TableProfile) error {
	query := fmt.Sprintf(`SELECT COUNT(*) FROM "%s"`, tableName)
	err := atd.db.QueryRowContext(ctx, query).Scan(&profile.Stats.TotalRows)
	profile.RowCount = profile.Stats.TotalRows
	return err
}

func (atd *AdvancedTableDetector) getColumnInfo(ctx context.Context, tableName string, profile *TableProfile) error {
	query := `
        SELECT column_name, data_type, is_nullable
        FROM information_schema.columns
        WHERE table_name = $1
        ORDER BY ordinal_position
    `

	rows, err := atd.db.QueryContext(ctx, query, tableName)
	if err != nil {
		return err
	}
	defer rows.Close()

	for rows.Next() {
		var colName, dataType, isNullable string
		if err := rows.Scan(&colName, &dataType, &isNullable); err != nil {
			continue
		}

		col := ColumnProfile{
			Name:                colName,
			DataType:            dataType,
			ValueFrequency:      make(map[interface{}]int),
			PatternDistribution: make(map[string]int),
		}

		profile.ColumnProfiles = append(profile.ColumnProfiles, col)
	}

	profile.Stats.TotalColumns = len(profile.ColumnProfiles)
	return nil
}

func (atd *AdvancedTableDetector) deepAnalyzeColumns(ctx context.Context, tableName string, profile *TableProfile) error {
	var wg sync.WaitGroup
	errChan := make(chan error, len(profile.ColumnProfiles))
	semaphore := make(chan struct{}, 5)

	for i := range profile.ColumnProfiles {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			semaphore <- struct{}{}
			defer func() { <-semaphore }()

			col := &profile.ColumnProfiles[idx]

			atd.getColumnStatistics(ctx, tableName, col)
			atd.getValueFrequency(ctx, tableName, col)
			col.CardinalityType = atd.determineCardinality(col)
			col.InferredType = atd.inferDataType(col)
			atd.findPatterns(ctx, tableName, col)
			atd.detectAnomalies(ctx, tableName, col)
			atd.calculateDistributionMetrics(col)

		}(i)
	}

	wg.Wait()
	close(errChan)

	for err := range errChan {
		if err != nil {
			return err
		}
	}

	return nil
}

func (atd *AdvancedTableDetector) getValueFrequency(ctx context.Context, tableName string, col *ColumnProfile) {
	query := fmt.Sprintf(`
        SELECT "%s", COUNT(*) as freq
        FROM "%s"
        WHERE "%s" IS NOT NULL
        GROUP BY "%s"
        ORDER BY freq DESC
        LIMIT 100
    `, col.Name, tableName, col.Name, col.Name)

	rows, err := atd.db.QueryContext(ctx, query)
	if err != nil {
		return
	}
	defer rows.Close()

	col.ValueFrequency = make(map[interface{}]int)
	for rows.Next() {
		var value interface{}
		var freq int
		if err := rows.Scan(&value, &freq); err != nil {
			continue
		}
		col.ValueFrequency[value] = freq
	}
}

func (atd *AdvancedTableDetector) determineCardinality(col *ColumnProfile) CardinalityType {
	if col.DistinctCount == 1 {
		return CardConstant
	}

	total := float64(col.DistinctCount + col.NullCount)
	if total == 0 {
		return CardUnknown
	}

	ratio := float64(col.DistinctCount) / total

	if ratio > 0.99 {
		return CardUnique
	} else if ratio > 0.5 {
		return CardHigh
	} else if ratio > 0.1 {
		return CardMedium
	}

	return CardLow
}

func (atd *AdvancedTableDetector) inferDataType(col *ColumnProfile) InferredDataType {
	typeName := strings.ToLower(col.DataType)

	if strings.Contains(typeName, "int") ||
		strings.Contains(typeName, "decimal") ||
		strings.Contains(typeName, "numeric") ||
		strings.Contains(typeName, "float") ||
		strings.Contains(typeName, "double") {

		if col.CardinalityType == CardLow && col.DistinctCount < 20 {
			return TypeOrdinal
		}

		if col.MinValue != nil && col.MaxValue != nil {
			minFloat, maxFloat := toFloat64(col.MinValue), toFloat64(col.MaxValue)
			if math.Floor(minFloat) == minFloat && math.Floor(maxFloat) == maxFloat {
				return TypeNumericDiscrete
			}
		}

		return TypeNumericContinuous
	}

	if strings.Contains(typeName, "date") ||
		strings.Contains(typeName, "time") ||
		strings.Contains(typeName, "timestamp") {
		return TypeTemporal
	}

	if strings.Contains(typeName, "bool") {
		return TypeBoolean
	}

	if strings.Contains(typeName, "json") {
		return TypeJSON
	}

	if strings.Contains(typeName, "text") || strings.Contains(typeName, "varchar") || strings.Contains(typeName, "char") {
		return atd.inferTextType(col)
	}

	return TypeUnknown
}

func (atd *AdvancedTableDetector) inferTextType(col *ColumnProfile) InferredDataType {
	if len(col.ValueFrequency) == 0 {
		return TypeText
	}

	samples := make([]string, 0, 10)
	for val := range col.ValueFrequency {
		if str, ok := val.(string); ok {
			samples = append(samples, str)
			if len(samples) >= 10 {
				break
			}
		}
	}

	patterns := map[*regexp.Regexp]InferredDataType{
		regexp.MustCompile(`^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$`):               TypeEmail,
		regexp.MustCompile(`^(https?:\/\/)?([\da-z\.-]+)\.([a-z\.]{2,6})([\/\w \.-]*)*\/?$`): TypeURL,
		regexp.MustCompile(`^\+\d{1,3}\s?\(?\d{1,4}\)?[\s.-]?\d{3}[\s.-]?\d{4}$`):            TypePhone,
		regexp.MustCompile(`^\d{4}-\d{4}-\d{4}-\d{4}$`):                                      TypeCreditCard,
		regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`): TypeUUID,
		regexp.MustCompile(`^\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}$`):                           TypeIPAddress,
		regexp.MustCompile(`^\d{5}(-\d{4})?$`):                                               TypePostalCode,
		regexp.MustCompile(`^-?\d+\.\d+,-?\d+\.\d+$`):                                        TypeCoordinates,
	}

	for pattern, dataType := range patterns {
		matchCount := 0
		for _, sample := range samples {
			if pattern.MatchString(sample) {
				matchCount++
			}
		}

		if len(samples) > 0 && float64(matchCount)/float64(len(samples)) > 0.8 {
			return dataType
		}
	}

	return TypeText
}

func (atd *AdvancedTableDetector) getColumnStatistics(ctx context.Context, tableName string, col *ColumnProfile) {
	// Primeiro, precisamos determinar o tipo para a query
	// Para simplificar, vamos fazer uma query genérica primeiro
	query := fmt.Sprintf(`
        SELECT 
            COUNT(*) as total,
            COUNT(DISTINCT "%s") as distinct_count,
            SUM(CASE WHEN "%s" IS NULL THEN 1 ELSE 0 END) as null_count
        FROM "%s"
    `, col.Name, col.Name, tableName)

	var total, distinctCount, nullCount sql.NullInt64
	err := atd.db.QueryRowContext(ctx, query).Scan(&total, &distinctCount, &nullCount)

	if err == nil {
		if distinctCount.Valid {
			col.DistinctCount = distinctCount.Int64
		}
		if nullCount.Valid {
			col.NullCount = nullCount.Int64
		}
		if total.Valid && total.Int64 > 0 {
			col.NullRatio = float64(col.NullCount) / float64(total.Int64)
			col.UniqueRatio = float64(col.DistinctCount) / float64(total.Int64)
		}
	}

	// Se for numérico, tenta pegar estatísticas adicionais
	if strings.Contains(strings.ToLower(col.DataType), "int") ||
		strings.Contains(strings.ToLower(col.DataType), "decimal") ||
		strings.Contains(strings.ToLower(col.DataType), "float") {

		numericQuery := fmt.Sprintf(`
            SELECT 
                MIN("%s") as min_val,
                MAX("%s") as max_val,
                AVG("%s") as mean_val,
                COALESCE(STDDEV("%s"), 0) as stddev_val
            FROM "%s"
            WHERE "%s" IS NOT NULL
        `, col.Name, col.Name, col.Name, col.Name, tableName, col.Name)

		var minVal, maxVal, meanVal, stddevVal sql.NullFloat64
		err := atd.db.QueryRowContext(ctx, numericQuery).Scan(&minVal, &maxVal, &meanVal, &stddevVal)

		if err == nil {
			if minVal.Valid {
				col.MinValue = minVal.Float64
			}
			if maxVal.Valid {
				col.MaxValue = maxVal.Float64
			}
			col.Mean = meanVal.Float64
			col.StdDev = stddevVal.Float64
		}
	}
}

func (atd *AdvancedTableDetector) findPatterns(ctx context.Context, tableName string, col *ColumnProfile) {
	if col.InferredType != TypeText && !strings.Contains(strings.ToLower(col.DataType), "varchar") {
		return
	}

	query := fmt.Sprintf(`
        SELECT "%s" 
        FROM "%s" 
        WHERE "%s" IS NOT NULL 
        LIMIT 1000
    `, col.Name, tableName, col.Name)

	rows, err := atd.db.QueryContext(ctx, query)
	if err != nil {
		return
	}
	defer rows.Close()

	patternCounts := make(map[string]int)
	var samples []string

	for rows.Next() {
		var value string
		if err := rows.Scan(&value); err != nil {
			continue
		}

		samples = append(samples, value)
		pattern := atd.patternMatcher.ExtractPattern(value)
		patternCounts[pattern]++
	}

	var maxCount int
	for pattern, count := range patternCounts {
		if count > maxCount {
			maxCount = count
			col.MostCommonPattern = pattern
		}
	}

	col.PatternDistribution = patternCounts

	if len(samples) > 10 && float64(maxCount)/float64(len(samples)) > 0.8 {
		col.RegexPattern = atd.patternMatcher.GenerateRegex(samples)
	}
}

func (atd *AdvancedTableDetector) detectAnomalies(ctx context.Context, tableName string, col *ColumnProfile) {
	anomalies := []DataAnomaly{}

	if (col.InferredType == TypeNumericContinuous || col.InferredType == TypeNumericDiscrete) && col.StdDev > 0 {
		query := fmt.Sprintf(`
            SELECT "%s" 
            FROM "%s" 
            WHERE "%s" IS NOT NULL
            LIMIT 10000
        `, col.Name, tableName, col.Name)

		rows, err := atd.db.QueryContext(ctx, query)
		if err != nil {
			return
		}
		defer rows.Close()

		var values []float64
		for rows.Next() {
			var val float64
			if err := rows.Scan(&val); err == nil {
				values = append(values, val)
			}
		}

		for _, val := range values {
			if col.StdDev > 0 {
				zScore := math.Abs((val - col.Mean) / col.StdDev)
				if zScore > 3 {
					anomalies = append(anomalies, DataAnomaly{
						Type:        "statistical_outlier",
						Value:       val,
						Severity:    math.Min(1.0, zScore/10),
						Description: fmt.Sprintf("Value %.2f is %.1f standard deviations from mean", val, zScore),
					})
				}
			}
		}
	}

	if col.NullRatio > 0.3 && col.NullRatio < 0.7 {
		anomalies = append(anomalies, DataAnomaly{
			Type:        "high_null_ratio",
			Value:       nil,
			Severity:    0.5,
			Description: fmt.Sprintf("Column has %.1f%% null values, indicating possible data quality issues", col.NullRatio*100),
		})
	}

	if col.CardinalityType == CardConstant && col.InferredType != TypeBoolean {
		anomalies = append(anomalies, DataAnomaly{
			Type:        "constant_value",
			Value:       col.MinValue,
			Severity:    0.3,
			Description: "Column contains only constant values, may be redundant",
		})
	}

	col.Anomalies = anomalies
}

func (atd *AdvancedTableDetector) calculateDistributionMetrics(col *ColumnProfile) {
	if col.InferredType != TypeNumericContinuous && col.InferredType != TypeNumericDiscrete {
		return
	}

	if col.StdDev > 0 {
		if col.Median > 0 {
			col.Skewness = 3 * (col.Mean - col.Median) / col.StdDev
		}
		col.Variance = col.StdDev * col.StdDev
	}
}

func (atd *AdvancedTableDetector) inferSemanticTypes(profile *TableProfile) {
	for i := range profile.ColumnProfiles {
		col := &profile.ColumnProfiles[i]
		colName := strings.ToLower(col.Name)

		semanticPatterns := map[string]SemanticType{
			"name":        SemanticPersonName,
			"full_name":   SemanticPersonName,
			"company":     SemanticCompanyName,
			"product":     SemanticProductCode,
			"price":       SemanticCurrency,
			"amount":      SemanticCurrency,
			"percentage":  SemanticPercentage,
			"pct":         SemanticPercentage,
			"age":         SemanticAge,
			"gender":      SemanticGender,
			"country":     SemanticCountry,
			"city":        SemanticCity,
			"address":     SemanticAddress,
			"birth":       SemanticDateOfBirth,
			"dob":         SemanticDateOfBirth,
			"transaction": SemanticTransactionID,
			"status":      SemanticStatus,
			"category":    SemanticCategory,
			"score":       SemanticScore,
			"rank":        SemanticRank,
			"id":          SemanticIdentifier,
			"_id":         SemanticPrimaryKey,
			"fk_":         SemanticForeignKey,
		}

		for pattern, semType := range semanticPatterns {
			if strings.Contains(colName, pattern) {
				col.SemanticType = semType
				col.Confidence = 0.7
				break
			}
		}

		if col.SemanticType == SemanticUnknown && col.InferredType == TypeText {
			for val := range col.ValueFrequency {
				if str, ok := val.(string); ok {
					if regexp.MustCompile(`^[A-Z][a-z]+ [A-Z][a-z]+$`).MatchString(str) {
						col.SemanticType = SemanticPersonName
						col.Confidence = 0.8
						break
					}
				}
			}
		}
	}
}

func (atd *AdvancedTableDetector) detectRelationships(ctx context.Context, tableName string, profile *TableProfile) error {
	// Detect foreign keys from information_schema
	query := `
        SELECT
            kcu.column_name,
            ccu.table_name AS foreign_table_name,
            ccu.column_name AS foreign_column_name,
            tc.constraint_name
        FROM information_schema.table_constraints tc
        JOIN information_schema.key_column_usage kcu
            ON tc.constraint_name = kcu.constraint_name
        JOIN information_schema.constraint_column_usage ccu
            ON ccu.constraint_name = tc.constraint_name
        WHERE tc.constraint_type = 'FOREIGN KEY'
            AND tc.table_name = $1
    `

	rows, err := atd.db.QueryContext(ctx, query, tableName)
	if err != nil {
		return nil // Não é erro crítico
	}
	defer rows.Close()

	for rows.Next() {
		var colName, refTable, refColumn, constraintName string
		if err := rows.Scan(&colName, &refTable, &refColumn, &constraintName); err != nil {
			continue
		}

		profile.ForeignKeys = append(profile.ForeignKeys, ForeignKeyProfile{
			ColumnName:       colName,
			ReferencedTable:  refTable,
			ReferencedColumn: refColumn,
			Name:             constraintName,
		})
	}

	return nil
}

func (atd *AdvancedTableDetector) calculateCorrelations(profile *TableProfile) {
	numericCols := make([]*ColumnProfile, 0)
	for i := range profile.ColumnProfiles {
		col := &profile.ColumnProfiles[i]
		if col.InferredType == TypeNumericContinuous || col.InferredType == TypeNumericDiscrete {
			numericCols = append(numericCols, col)
		}
	}

	if len(numericCols) < 2 {
		return
	}

	for _, col1 := range numericCols {
		profile.DataProfile.CorrelationMatrix[col1.Name] = make(map[string]float64)
		for _, col2 := range numericCols {
			if col1.Name == col2.Name {
				profile.DataProfile.CorrelationMatrix[col1.Name][col2.Name] = 1.0
			} else {
				profile.DataProfile.CorrelationMatrix[col1.Name][col2.Name] = 0.0
			}
		}
	}
}

func (atd *AdvancedTableDetector) detectColumnClusters(profile *TableProfile) {
	clusters := make(map[string][]string)

	for i := range profile.ColumnProfiles {
		col := &profile.ColumnProfiles[i]
		if col.SemanticType != SemanticUnknown {
			clusterKey := fmt.Sprintf("%d", col.SemanticType)
			clusters[clusterKey] = append(clusters[clusterKey], col.Name)
		}
	}

	clusterGroups := make([]ClusterGroup, 0)
	for key, cols := range clusters {
		if len(cols) > 1 {
			clusterGroups = append(clusterGroups, ClusterGroup{
				ID:          hashString(key),
				Columns:     cols,
				Similarity:  0.8,
				Description: fmt.Sprintf("Columns with semantic type similarity"),
			})
		}
	}

	profile.DataProfile.ClusterGroups = clusterGroups
}

func (atd *AdvancedTableDetector) calculateQualityScores(profile *TableProfile) {
	totalRows := float64(profile.Stats.TotalRows)
	if totalRows == 0 {
		totalRows = 1
	}

	totalCells := totalRows * float64(len(profile.ColumnProfiles))

	var totalNulls float64
	for _, col := range profile.ColumnProfiles {
		totalNulls += float64(col.NullCount)
	}

	if totalCells > 0 {
		profile.Stats.CompletenessScore = 1.0 - (totalNulls / totalCells)
	} else {
		profile.Stats.CompletenessScore = 0
	}

	var uniquenessSum float64
	for _, col := range profile.ColumnProfiles {
		uniquenessSum += col.UniqueRatio
	}
	if len(profile.ColumnProfiles) > 0 {
		profile.Stats.UniquenessScore = uniquenessSum / float64(len(profile.ColumnProfiles))
	} else {
		profile.Stats.UniquenessScore = 0
	}

	var freshnessSum float64
	var temporalCount int
	for _, col := range profile.ColumnProfiles {
		if col.InferredType == TypeTemporal && col.MaxValue != nil {
			if maxTime, ok := col.MaxValue.(time.Time); ok {
				age := time.Since(maxTime).Hours() / 24
				freshness := math.Max(0, 1.0-age/365)
				freshnessSum += freshness
				temporalCount++
			}
		}
	}

	if temporalCount > 0 {
		profile.Stats.FreshnessScore = freshnessSum / float64(temporalCount)
	} else {
		profile.Stats.FreshnessScore = 0.5
	}

	for i := range profile.ColumnProfiles {
		col := &profile.ColumnProfiles[i]
		quality := 1.0

		quality -= col.NullRatio * 0.3
		quality -= float64(len(col.Anomalies)) * 0.1

		if col.CardinalityType != CardConstant {
			quality += col.UniqueRatio * 0.2
		}

		col.QualityScore = math.Max(0, math.Min(1, quality))
	}
}

// PatternMatcher
type PatternMatcher struct {
	digitPattern   *regexp.Regexp
	letterPattern  *regexp.Regexp
	specialPattern *regexp.Regexp
}

func NewPatternMatcher() *PatternMatcher {
	return &PatternMatcher{
		digitPattern:   regexp.MustCompile(`\d`),
		letterPattern:  regexp.MustCompile(`[A-Za-z]`),
		specialPattern: regexp.MustCompile(`[^A-Za-z0-9]`),
	}
}

func (pm *PatternMatcher) ExtractPattern(value string) string {
	pattern := make([]byte, len(value))

	for i, ch := range value {
		switch {
		case ch >= '0' && ch <= '9':
			pattern[i] = '9'
		case ch >= 'A' && ch <= 'Z':
			pattern[i] = 'A'
		case ch >= 'a' && ch <= 'z':
			pattern[i] = 'a'
		default:
			pattern[i] = 'X'
		}
	}

	return string(pattern)
}

func (pm *PatternMatcher) GenerateRegex(samples []string) string {
	if len(samples) == 0 {
		return ".*"
	}

	pattern := pm.ExtractPattern(samples[0])

	for _, sample := range samples[1:] {
		currentPattern := pm.ExtractPattern(sample)
		if currentPattern != pattern {
			return ".*"
		}
	}

	regex := ""
	for _, ch := range pattern {
		switch ch {
		case '9':
			regex += `\d`
		case 'A':
			regex += `[A-Z]`
		case 'a':
			regex += `[a-z]`
		default:
			regex += `\W`
		}
	}

	return "^" + regex + "$"
}

// RelationshipGraph
type RelationshipGraph struct {
	nodes map[string]*TableNode
	edges []RelationshipEdge
}

type TableNode struct {
	Name    string
	Profile *TableProfile
}

type RelationshipEdge struct {
	From       string
	To         string
	Type       string
	Confidence float64
	Columns    []string
}

func NewRelationshipGraph() *RelationshipGraph {
	return &RelationshipGraph{
		nodes: make(map[string]*TableNode),
		edges: []RelationshipEdge{},
	}
}

// Funções auxiliares
func toFloat64(val interface{}) float64 {
	switch v := val.(type) {
	case float64:
		return v
	case float32:
		return float64(v)
	case int:
		return float64(v)
	case int64:
		return float64(v)
	case int32:
		return float64(v)
	case int16:
		return float64(v)
	case int8:
		return float64(v)
	case uint:
		return float64(v)
	case uint64:
		return float64(v)
	case uint32:
		return float64(v)
	case uint16:
		return float64(v)
	case uint8:
		return float64(v)
	default:
		return 0
	}
}

func hashString(s string) int {
	h := fnv.New32a()
	h.Write([]byte(s))
	return int(h.Sum32())
}
