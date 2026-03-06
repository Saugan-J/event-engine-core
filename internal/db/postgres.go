package db

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	_ "github.com/lib/pq"

	"github.com/pente-ai/event-engine/pkg/logger"
)

// PostgresDB handles PostgreSQL operations for:
// - User metadata
// - Invoice truth/records
// - Billing snapshots
type PostgresDB struct {
	db  *sql.DB
	log *logger.Logger
}

// NewPostgresDB creates a new PostgreSQL connection
func NewPostgresDB(dsn string, log *logger.Logger) (*PostgresDB, error) {
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, fmt.Errorf("failed to open postgres: %w", err)
	}

	// Configure connection pool
	db.SetMaxOpenConns(25)
	db.SetMaxIdleConns(10)
	db.SetConnMaxLifetime(5 * time.Minute)

	// Test connection
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := db.PingContext(ctx); err != nil {
		return nil, fmt.Errorf("postgres ping failed: %w", err)
	}

	return &PostgresDB{
		db:  db,
		log: log.WithService("postgres"),
	}, nil
}

// DB returns the underlying sql.DB
func (p *PostgresDB) DB() *sql.DB {
	return p.db
}

// GetCustomerLimits retrieves limits for a customer
func (p *PostgresDB) GetCustomerLimits(ctx context.Context, customerID string) (*CustomerLimits, error) {
	// Use string formatting as a workaround for pq driver UUID type inference issues
	query := fmt.Sprintf(`
		SELECT customer_id, input_tokens_limit, output_tokens_limit, api_calls_limit
		FROM customer_limits
		WHERE customer_id = '%s'
	`, customerID)

	var limits CustomerLimits
	err := p.db.QueryRowContext(ctx, query).Scan(
		&limits.CustomerID,
		&limits.InputTokensLimit,
		&limits.OutputTokensLimit,
		&limits.APICallsLimit,
	)

	if err == sql.ErrNoRows {
		return nil, fmt.Errorf("customer limits not found for customer_id: %s", customerID)
	}

	if err != nil {
		return nil, fmt.Errorf("failed to get customer limits: %w", err)
	}

	return &limits, nil
}

// Organization represents an organization/tenant
type Organization struct {
	ID          string    `json:"id"`
	Name        string    `json:"name"`
	BillingPlan string    `json:"billing_plan"`
	CreatedAt   time.Time `json:"created_at"`
}

// User represents a user within an organization
type User struct {
	ID        string    `json:"id"`
	OrgID     string    `json:"org_id"`
	Email     string    `json:"email"`
	Role      string    `json:"role"`
	CreatedAt time.Time `json:"created_at"`
}

// Invoice represents a billing invoice
type Invoice struct {
	ID          string    `json:"id"`
	OrgID       string    `json:"org_id"`
	Amount      float64   `json:"amount"`
	Currency    string    `json:"currency"`
	Status      string    `json:"status"`
	PeriodStart time.Time `json:"period_start"`
	PeriodEnd   time.Time `json:"period_end"`
	CreatedAt   time.Time `json:"created_at"`
}

// UsageSnapshot stores periodic billing snapshots for reconciliation
type UsageSnapshot struct {
	ID          string    `json:"id"`
	OrgID       string    `json:"org_id"`
	TotalUsage  float64   `json:"total_usage"`
	EventCount  int64     `json:"event_count"`
	SnapshotAt  time.Time `json:"snapshot_at"`
}

// CustomerLimits represents customer usage limits
type CustomerLimits struct {
	CustomerID        string `json:"customer_id"`
	InputTokensLimit  *int64 `json:"input_tokens_limit"`
	OutputTokensLimit *int64 `json:"output_tokens_limit"`
	APICallsLimit     *int64 `json:"api_calls_limit"`
}

// --- Organization Operations ---

// GetOrganization retrieves an organization by ID
func (p *PostgresDB) GetOrganization(ctx context.Context, orgID string) (*Organization, error) {
	query := `SELECT id, name, billing_plan, created_at FROM organizations WHERE id = $1`
	
	var org Organization
	err := p.db.QueryRowContext(ctx, query, orgID).Scan(
		&org.ID, &org.Name, &org.BillingPlan, &org.CreatedAt,
	)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}

	return &org, nil
}

// CreateOrganization creates a new organization
func (p *PostgresDB) CreateOrganization(ctx context.Context, org *Organization) error {
	query := `
		INSERT INTO organizations (id, name, billing_plan, created_at)
		VALUES ($1, $2, $3, $4)
	`
	_, err := p.db.ExecContext(ctx, query, org.ID, org.Name, org.BillingPlan, time.Now())
	return err
}

// --- Invoice Operations ---

// CreateInvoice creates a new invoice record
func (p *PostgresDB) CreateInvoice(ctx context.Context, invoice *Invoice) error {
	query := `
		INSERT INTO invoices (id, org_id, amount, currency, status, period_start, period_end, created_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
	`
	_, err := p.db.ExecContext(ctx, query,
		invoice.ID, invoice.OrgID, invoice.Amount, invoice.Currency,
		invoice.Status, invoice.PeriodStart, invoice.PeriodEnd, time.Now(),
	)
	return err
}

// GetInvoicesByOrg retrieves all invoices for an organization
func (p *PostgresDB) GetInvoicesByOrg(ctx context.Context, orgID string) ([]*Invoice, error) {
	query := `
		SELECT id, org_id, amount, currency, status, period_start, period_end, created_at
		FROM invoices WHERE org_id = $1 ORDER BY created_at DESC
	`
	
	rows, err := p.db.QueryContext(ctx, query, orgID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var invoices []*Invoice
	for rows.Next() {
		var inv Invoice
		if err := rows.Scan(
			&inv.ID, &inv.OrgID, &inv.Amount, &inv.Currency,
			&inv.Status, &inv.PeriodStart, &inv.PeriodEnd, &inv.CreatedAt,
		); err != nil {
			return nil, err
		}
		invoices = append(invoices, &inv)
	}

	return invoices, rows.Err()
}

// --- Usage Snapshot Operations ---

// SaveUsageSnapshot saves a periodic usage snapshot for reconciliation
func (p *PostgresDB) SaveUsageSnapshot(ctx context.Context, snapshot *UsageSnapshot) error {
	query := `
		INSERT INTO usage_snapshots (id, org_id, total_usage, event_count, snapshot_at)
		VALUES ($1, $2, $3, $4, $5)
	`
	_, err := p.db.ExecContext(ctx, query,
		snapshot.ID, snapshot.OrgID, snapshot.TotalUsage, snapshot.EventCount, snapshot.SnapshotAt,
	)
	return err
}

// GetLatestSnapshot retrieves the latest usage snapshot for an org
func (p *PostgresDB) GetLatestSnapshot(ctx context.Context, orgID string) (*UsageSnapshot, error) {
	query := `
		SELECT id, org_id, total_usage, event_count, snapshot_at
		FROM usage_snapshots WHERE org_id = $1 ORDER BY snapshot_at DESC LIMIT 1
	`
	
	var snap UsageSnapshot
	err := p.db.QueryRowContext(ctx, query, orgID).Scan(
		&snap.ID, &snap.OrgID, &snap.TotalUsage, &snap.EventCount, &snap.SnapshotAt,
	)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}

	return &snap, nil
}

// --- Validation Operations (used during event ingestion) ---

// OrgExists checks if an organization exists in PostgreSQL (fast boolean check)
func (p *PostgresDB) OrgExists(ctx context.Context, orgID string) (bool, error) {
	query := `SELECT EXISTS(SELECT 1 FROM organizations WHERE id = $1)`
	var exists bool
	err := p.db.QueryRowContext(ctx, query, orgID).Scan(&exists)
	if err != nil {
		return false, fmt.Errorf("org existence check failed: %w", err)
	}
	return exists, nil
}

// UserExistsInOrg checks if a user belongs to a specific organization
func (p *PostgresDB) UserExistsInOrg(ctx context.Context, userID, orgID string) (bool, error) {
	query := `SELECT EXISTS(SELECT 1 FROM users WHERE id = $1 AND org_id = $2)`
	var exists bool
	err := p.db.QueryRowContext(ctx, query, userID, orgID).Scan(&exists)
	if err != nil {
		return false, fmt.Errorf("user existence check failed: %w", err)
	}
	return exists, nil
}

// OrgsExistBatch checks multiple org IDs in a single query. Returns map[orgID]->exists.
func (p *PostgresDB) OrgsExistBatch(ctx context.Context, orgIDs []string) (map[string]bool, error) {
	if len(orgIDs) == 0 {
		return nil, nil
	}
	result := make(map[string]bool, len(orgIDs))
	for _, id := range orgIDs {
		result[id] = false
	}

	params := make([]interface{}, len(orgIDs))
	placeholders := ""
	for i, id := range orgIDs {
		if i > 0 {
			placeholders += ","
		}
		placeholders += fmt.Sprintf("$%d", i+1)
		params[i] = id
	}

	query := fmt.Sprintf("SELECT id FROM organizations WHERE id IN (%s)", placeholders)
	rows, err := p.db.QueryContext(ctx, query, params...)
	if err != nil {
		return nil, fmt.Errorf("batch org existence check failed: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		result[id] = true
	}
	return result, rows.Err()
}

// UsersExistInOrgBatch checks multiple user+org pairs in a single query.
// pairs is a slice of [2]string{userID, orgID}. Returns map["orgID:userID"]->exists.
func (p *PostgresDB) UsersExistInOrgBatch(ctx context.Context, pairs [][2]string) (map[string]bool, error) {
	if len(pairs) == 0 {
		return nil, nil
	}
	result := make(map[string]bool, len(pairs))
	for _, pair := range pairs {
		result[pair[1]+":"+pair[0]] = false
	}

	params := make([]interface{}, 0, len(pairs)*2)
	conditions := ""
	for i, pair := range pairs {
		if i > 0 {
			conditions += " OR "
		}
		conditions += fmt.Sprintf("(id=$%d AND org_id=$%d)", i*2+1, i*2+2)
		params = append(params, pair[0], pair[1]) // userID, orgID
	}

	query := fmt.Sprintf("SELECT id, org_id FROM users WHERE %s", conditions)
	rows, err := p.db.QueryContext(ctx, query, params...)
	if err != nil {
		return nil, fmt.Errorf("batch user existence check failed: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var userID, orgID string
		if err := rows.Scan(&userID, &orgID); err != nil {
			return nil, err
		}
		result[orgID+":"+userID] = true
	}
	return result, rows.Err()
}

// --- Utility ---

// Close closes the database connection
// Query executes a query that returns rows.
func (p *PostgresDB) Query(ctx context.Context, query string, args ...interface{}) (interface{}, error) {
	rows, err := p.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("postgres query error: %w", err)
	}
	return rows, nil
}

// Exec executes a query that does not return rows.
func (p *PostgresDB) Exec(ctx context.Context, query string, args ...interface{}) error {
	_, err := p.db.ExecContext(ctx, query, args...)
	if err != nil {
		return fmt.Errorf("postgres exec error: %w", err)
	}
	return nil
}

func (p *PostgresDB) Close() error {
	return p.db.Close()
}

// Ping checks database connectivity
func (p *PostgresDB) Ping(ctx context.Context) error {
	return p.db.PingContext(ctx)
}
