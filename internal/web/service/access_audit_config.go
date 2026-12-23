package service

import (
	"encoding/json"
	"errors"
	"strings"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/model"

	"gorm.io/gorm"
)

// Raw decisions are private to the stored settings. True allows literal unbound
// traffic matches, while false disables an ambiguous entry.
type storedAuditConfig struct {
	AuditConfig
	AdminTestRawMatches     map[string]bool `json:"adminTestRawMatches,omitempty"`
	TrustedClientRawMatches map[string]bool `json:"trustedClientRawMatches,omitempty"`
}

func loadAuditConfig(db *gorm.DB) (AuditConfig, error) {
	cfg := DefaultAuditConfig()
	var row model.Setting
	err := db.Where("key = ?", auditConfigSettingKey).First(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return cfg, nil
	}
	if err != nil {
		return cfg, err
	}
	stored := storedAuditConfig{AuditConfig: cfg}
	if err := json.Unmarshal([]byte(row.Value), &stored); err != nil || strings.TrimSpace(row.Value) == "null" {
		return cfg, errors.New("invalid stored audit configuration")
	}
	stored.adminTestRawMatches = stored.AdminTestRawMatches
	stored.trustedClientRawMatches = stored.TrustedClientRawMatches
	return normalizeAuditConfig(stored.AuditConfig), nil
}

func (s *AccessAuditService) GetConfig() AuditConfig {
	cfg, _ := s.LoadConfig()
	return cfg
}

// lockAuditConfigTx serializes audit config read-modify-write transactions on
// PostgreSQL where READ COMMITTED does not block concurrent reconciliations.
func lockAuditConfigTx(tx *gorm.DB) error {
	if !database.IsPostgresDB(tx) {
		return nil
	}
	return tx.Exec("SELECT pg_advisory_xact_lock(7281902)").Error
}

// LoadConfig distinguishes missing rules (valid defaults) from a failed read.
func (s *AccessAuditService) LoadConfig() (AuditConfig, error) {
	db := database.GetDB()
	if db == nil {
		return DefaultAuditConfig(), errors.New("database is not initialized")
	}
	cfg, err := loadAuditConfig(db)
	if err != nil || !hasUnresolvedAuditTrust(cfg) {
		return cfg, err
	}
	// Re-read inside the transaction so reconciliation cannot overwrite a save
	// or resolve from a different account snapshot than the one it commits.
	var reconciled AuditConfig
	if err := db.Transaction(func(tx *gorm.DB) error {
		if err := lockAuditConfigTx(tx); err != nil {
			return err
		}
		var err error
		reconciled, err = loadAuditConfig(tx)
		if err != nil || !hasUnresolvedAuditTrust(reconciled) {
			return err
		}
		reconciled, err = persistAuditConfig(tx, reconciled, reconciled)
		return err
	}); err != nil {
		// Entries awaiting a durable decision do not match any identity.
		return cfg, err
	}
	return reconciled, nil
}

func hasUnresolvedAuditTrust(cfg AuditConfig) bool {
	return hasUnresolvedClients(cfg.TrustedClients, cfg.trustedClientRawMatches) || hasUnresolvedClients(cfg.AdminTestClients, cfg.adminTestRawMatches)
}

func hasUnresolvedClients(clients []string, matches map[string]bool) bool {
	for _, entry := range clients {
		if id, stable := parseAuditAccountID(entry); stable {
			if entry != formatAuditAccountKey(id) {
				return true
			}
			continue
		}
		if _, decided := matches[auditIdentityFold(entry)]; !decided {
			return true
		}
	}
	return false
}

func resolveAuditClients(tx *gorm.DB, clients []string, decisions map[string]bool, previousEntries []string) ([]string, map[string]bool, error) {
	var identities *auditIdentityMap
	previous := make(map[string]struct{}, len(previousEntries))
	if hasUnresolvedClients(clients, decisions) {
		var err error
		identities, err = loadAuditIdentities(tx, true)
		if err != nil {
			return nil, nil, err
		}
		for _, entry := range previousEntries {
			previous[auditIdentityFold(entry)] = struct{}{}
		}
	}
	entries := make([]string, 0, len(clients))
	rawMatches := make(map[string]bool)
	for _, entry := range clients {
		if id, stable := parseAuditAccountID(entry); stable {
			entries = append(entries, formatAuditAccountKey(id))
			continue
		}
		folded := auditIdentityFold(entry)
		rawMatch, decided := decisions[folded]
		if !decided {
			_, legacyEntry := previous[folded]
			id, ambiguous := identities.trustedAccountCandidate(folded, legacyEntry)
			if id > 0 && !ambiguous {
				entries = append(entries, formatAuditAccountKey(id))
				continue
			}
			rawMatch = !ambiguous && !strings.Contains(entry, "/")
		}
		entries = append(entries, entry)
		rawMatches[folded] = rawMatch
	}
	return cleanClientList(entries), rawMatches, nil
}

func persistAuditConfig(tx *gorm.DB, cfg, previous AuditConfig) (AuditConfig, error) {
	cfg = normalizeAuditConfig(cfg)
	var err error
	cfg.TrustedClients, cfg.trustedClientRawMatches, err = resolveAuditClients(tx, cfg.TrustedClients, cfg.trustedClientRawMatches, previous.TrustedClients)
	if err != nil {
		return cfg, err
	}
	cfg.AdminTestClients, cfg.adminTestRawMatches, err = resolveAuditClients(tx, cfg.AdminTestClients, cfg.adminTestRawMatches, previous.AdminTestClients)
	if err != nil {
		return cfg, err
	}
	raw, err := json.Marshal(storedAuditConfig{AuditConfig: cfg, TrustedClientRawMatches: cfg.trustedClientRawMatches, AdminTestRawMatches: cfg.adminTestRawMatches})
	if err != nil {
		return cfg, err
	}
	return cfg, upsertSettingKV(tx, auditConfigSettingKey, string(raw))
}

func (s *AccessAuditService) SaveConfig(cfg AuditConfig, reevaluate bool) error {
	if err := validateAuditConfig(cfg); err != nil {
		return err
	}
	db := database.GetDB()
	if db == nil {
		return errors.New("database is not initialized")
	}
	if reevaluate {
		if err := auditHostCache.refresh(db); err != nil {
			return err
		}
	}
	auditIngestMu.Lock()
	defer auditIngestMu.Unlock()
	if err := db.Transaction(func(tx *gorm.DB) error {
		if err := lockAuditConfigTx(tx); err != nil {
			return err
		}
		current, err := loadAuditConfig(tx)
		if err != nil {
			return err
		}
		// Older clients omit this list. An explicit empty array clears it.
		if cfg.AdminTestClients == nil {
			cfg.AdminTestClients = current.AdminTestClients
		}
		cfg.adminTestRawMatches = current.adminTestRawMatches
		cfg.trustedClientRawMatches = current.trustedClientRawMatches
		_, err = persistAuditConfig(tx, cfg, current)
		return err
	}); err != nil {
		return err
	}
	if reevaluate {
		return s.reevaluateRulesLocked(db)
	}
	return nil
}
