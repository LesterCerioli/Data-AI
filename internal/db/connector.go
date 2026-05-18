package db

import (
	"context"
	"database/sql"
	"fmt"
	"sync"
	"time"

	_ "github.com/denisenkom/go-mssqldb"
	_ "github.com/go-sql-driver/mysql"
	_ "github.com/lib/pq"
	_ "github.com/sijms/go-ora/v2"
)

type DBType string

const (
	Postgres  DBType = "postgres"
	MySQL     DBType = "mysql"
	SQLServer DBType = "sqlserver"
	Oracle    DBType = "oracle"
)

type ConnectionConfig struct {
	Type     DBType
	Host     string
	Port     int
	User     string
	Password string
	Database string
	SSLMode  string
}

type DatabaseConnector struct {
	mu    sync.RWMutex
	conns map[string]*sql.DB
}

func NewDatabaseConnector() *DatabaseConnector {
	return &DatabaseConnector{
		conns: make(map[string]*sql.DB),
	}
}

func (dc *DatabaseConnector) Connect(ctx context.Context, config ConnectionConfig) (string, error) {
	connID := fmt.Sprintf("%s_%s_%d", config.Type, config.Host, config.Port)

	dc.mu.Lock()
	defer dc.mu.Unlock()

	if _, exists := dc.conns[connID]; exists {
		return connID, nil
	}

	dsn := buildDSN(config)
	db, err := sql.Open(string(config.Type), dsn)
	if err != nil {
		return "", fmt.Errorf("failed to open connection: %w", err)
	}

	db.SetMaxOpenConns(25)
	db.SetMaxIdleConns(10)
	db.SetConnMaxLifetime(5 * time.Minute)

	if err := db.PingContext(ctx); err != nil {
		return "", fmt.Errorf("failed to ping database: %w", err)
	}

	dc.conns[connID] = db
	return connID, nil
}

func buildDSN(config ConnectionConfig) string {
	switch config.Type {
	case Postgres:
		return fmt.Sprintf("host=%s port=%d user=%s password=%s dbname=%s sslmode=%s",
			config.Host, config.Port, config.User, config.Password, config.Database, config.SSLMode)
	case MySQL:
		return fmt.Sprintf("%s:%s@tcp(%s:%d)/%s?parseTime=true",
			config.User, config.Password, config.Host, config.Port, config.Database)
	case SQLServer:
		return fmt.Sprintf("sqlserver://%s:%s@%s:%d?database=%s",
			config.User, config.Password, config.Host, config.Port, config.Database)
	case Oracle:
		return fmt.Sprintf("oracle://%s:%s@%s:%d/%s",
			config.User, config.Password, config.Host, config.Port, config.Database)
	}
	return ""
}
