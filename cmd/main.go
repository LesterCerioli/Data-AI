package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/yourcompany/data-analyzer/internal/analyzer"
	"github.com/yourcompany/data-analyzer/internal/db"
	"github.com/yourcompany/data-analyzer/internal/detector"
	"github.com/yourcompany/data-analyzer/internal/nlp"
)

type AnalysisService struct {
	connector  *db.DatabaseConnector
	detector   *detector.TableDetector
	analyzer   *analyzer.InsightAnalyzer
	nlpService *nlp.NaturalLanguageService
}

func NewAnalysisService() *AnalysisService {
	return &AnalysisService{
		connector:  db.NewDatabaseConnector(),
		analyzer:   analyzer.NewInsightAnalyzer(),
		nlpService: nlp.NewNaturalLanguageService(),
	}
}

func (as *AnalysisService) RunAnalysis(ctx context.Context, config db.ConnectionConfig) error {
	// Connect to database (synchronous)
	connID, err := as.connector.Connect(ctx, config)
	if err != nil {
		return fmt.Errorf("connection failed: %w", err)
	}

	log.Printf("Connected to database: %s", connID)

	// Get connection
	// Note: You'd need to expose the connection from connector
	// For brevity, assume we have a method to get the DB

	// Detect tables (synchronous with goroutines inside)
	log.Println("Detecting tables and analyzing schema...")
	tables, err := as.detector.DetectAllTables(ctx)
	if err != nil {
		return fmt.Errorf("table detection failed: %w", err)
	}

	log.Printf("Detected %d tables", len(tables))

	// Generate insights (asynchronous - streaming)
	log.Println("Generating insights...")
	insights := as.analyzer.GenerateInsights(ctx, tables)

	// Process insights as they arrive
	var allInsights []interface{}
	for insight := range insights {
		// Convert to NLP description
		description := as.nlpService.GenerateDescription(insight)
		log.Printf("Insight: %s", description)
		allInsights = append(allInsights, insight)
	}

	// Generate final report
	report := as.nlpService.GenerateExecutiveSummary(allInsights)

	// Save report
	if err := saveReport(report, "analysis_report.md"); err != nil {
		log.Printf("Warning: failed to save report: %v", err)
	}

	fmt.Println("\n" + report)
	return nil
}

func saveReport(content, filename string) error {
	return os.WriteFile(filename, []byte(content), 0644)
}

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Handle graceful shutdown
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		<-sigChan
		log.Println("Shutting down gracefully...")
		cancel()
	}()

	// Example configuration
	config := db.ConnectionConfig{
		Type:     db.Postgres,
		Host:     "localhost",
		Port:     5432,
		User:     "user",
		Password: "password",
		Database: "testdb",
		SSLMode:  "disable",
	}

	service := NewAnalysisService()

	// Run analysis with timeout
	analysisCtx, analysisCancel := context.WithTimeout(ctx, 30*time.Minute)
	defer analysisCancel()

	if err := service.RunAnalysis(analysisCtx, config); err != nil {
		log.Fatalf("Analysis failed: %v", err)
	}

	log.Println("Analysis completed successfully")
}
