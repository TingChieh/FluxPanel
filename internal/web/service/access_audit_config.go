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
	TrustedClientRawMatches map[string]bool `json:"trustedClientRawMatches,omitempty"`
}

func loadAuditConfig(db *gorm.DB) (AuditConfig, error) {
	cfg := DefaultAuditConfig()
	var row model.Setting
	err := db.Where("`key` = ?", auditConfigSettingKey).First(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return cfg, nil
	}
	if err != nil {
		return cfg, err
	}
	stored := storedAuditConfig{AuditConfig: cfg}
	if err := json.Unmarshal([]byte(row.Value), &stored); err != nil {
		return cfg, nil
	}
	stored.trustedClientRawMatches = stored.TrustedClientRawMatches
	return normalizeAuditConfig(stored.AuditConfig), nil
}

func (s *AccessAuditService) GetConfig() AuditConfig {
	db := database.GetDB()
	if db == nil {
		return DefaultAuditConfig()
	}
	cfg, err := loadAuditConfig(db)
	if err != nil || !hasUnresolvedAuditTrust(cfg) {
		return cfg
	}
	// Re-read inside the transaction so reconciliation cannot overwrite a save
	// or resolve from a different account snapshot than the one it commits.
	var reconciled AuditConfig
	if err := db.Transaction(func(tx *gorm.DB) error {
		var err error
		reconciled, err = loadAuditConfig(tx)
		if err != nil || !hasUnresolvedAuditTrust(reconciled) {
			return err
		}
		reconciled, err = persistAuditConfig(tx, reconciled, reconciled.TrustedClients)
		return err
	}); err != nil {
		// Entries awaiting a durable decision do not match any identity.
		return cfg
	}
	return reconciled
}

func hasUnresolvedAuditTrust(cfg AuditConfig) bool {
	for _, entry := range cfg.TrustedClients {
		if id, stable := parseAuditAccountID(entry); stable {
			if entry != formatAuditAccountKey(id) {
				return true
			}
			continue
		}
		if _, decided := cfg.trustedClientRawMatches[auditIdentityFold(entry)]; !decided {
			return true
		}
	}
	return false
}

func needsTrustIdentityLookup(cfg AuditConfig) bool {
	for _, entry := range cfg.TrustedClients {
		if _, stable := parseAuditAccountID(entry); stable {
			continue
		}
		if _, decided := cfg.trustedClientRawMatches[auditIdentityFold(entry)]; !decided {
			return true
		}
	}
	return false
}

func persistAuditConfig(tx *gorm.DB, cfg AuditConfig, previousEntries []string) (AuditConfig, error) {
	cfg = normalizeAuditConfig(cfg)
	var identities *auditIdentityMap
	previous := make(map[string]struct{}, len(previousEntries))
	if needsTrustIdentityLookup(cfg) {
		var err error
		identities, err = loadAuditIdentities(tx, true)
		if err != nil {
			return cfg, err
		}
		for _, entry := range previousEntries {
			previous[auditIdentityFold(entry)] = struct{}{}
		}
	}
	entries := make([]string, 0, len(cfg.TrustedClients))
	rawMatches := make(map[string]bool)
	for _, entry := range cfg.TrustedClients {
		if id, stable := parseAuditAccountID(entry); stable {
			entries = append(entries, formatAuditAccountKey(id))
			continue
		}
		folded := auditIdentityFold(entry)
		rawMatch, decided := cfg.trustedClientRawMatches[folded]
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
	cfg.TrustedClients = cleanClientList(entries)
	cfg.trustedClientRawMatches = rawMatches
	raw, err := json.Marshal(storedAuditConfig{AuditConfig: cfg, TrustedClientRawMatches: rawMatches})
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
	auditIngestMu.Lock()
	defer auditIngestMu.Unlock()
	if err := db.Transaction(func(tx *gorm.DB) error {
		current, err := loadAuditConfig(tx)
		if err != nil {
			return err
		}
		cfg.trustedClientRawMatches = current.trustedClientRawMatches
		_, err = persistAuditConfig(tx, cfg, current.TrustedClients)
		return err
	}); err != nil {
		return err
	}
	if reevaluate {
		return s.ReevaluateRules()
	}
	return nil
}
