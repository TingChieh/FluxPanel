package service

import (
	"errors"
	"sort"
	"strings"
	"unicode"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/util/common"

	"github.com/jackc/pgx/v5/pgconn"
	"golang.org/x/text/cases"
	"golang.org/x/text/unicode/norm"
	"gorm.io/gorm"
)

// accountNameKey is the single uniqueness and lookup key for account names:
// NFKC + locale-free full case fold, with Turkic dotted/dotless i merged into i.
func accountNameKey(name string) string {
	folded := norm.NFKC.String(cases.Fold().String(norm.NFKC.String(name)))
	merged := norm.NFKC.String(mergeTurkicI(norm.NFD.String(folded)))
	// Trim last: NFKC turns spacing marks such as U+00A8 into a leading space.
	return strings.TrimSpace(strings.Map(foldCherokeeToCapital, merged))
}

// foldCherokeeToCapital applies CaseFolding.txt's Cherokee rule (small -> capital);
// x/text's Fold maps both directions, so U+13A0 and U+AB70 swap on every call.
func foldCherokeeToCapital(r rune) rune {
	if unicode.Is(unicode.Cherokee, r) {
		return unicode.ToUpper(r)
	}
	return r
}

// mergeTurkicI takes NFD input; it maps ı to i and drops every U+0307 that canonical
// ordering leaves attached to an i, so İ+U+0301 recomposes to the same í as i+U+0301.
func mergeTurkicI(nfd string) string {
	var b strings.Builder
	b.Grow(len(nfd))
	dotAttachesToI := false
	for _, r := range nfd {
		if r == '\u0131' {
			r = 'i'
		}
		switch {
		case r == 'i':
			dotAttachesToI = true
		case r == '\u0307' && dotAttachesToI:
			continue
		default:
			if ccc := norm.NFD.PropertiesString(string(r)).CCC(); ccc == 0 || ccc >= 230 {
				dotAttachesToI = false
			}
		}
		b.WriteRune(r)
	}
	return b.String()
}

type accountNameRow struct {
	Id   int
	Name string
}

// accountsWithNameKeyTx scans in Go because SQLite LOWER() folds ASCII only.
func accountsWithNameKeyTx(tx *gorm.DB, key string, excludeID int) ([]accountNameRow, error) {
	var rows []accountNameRow
	if err := tx.Model(&model.ClientAccount{}).Select("id", "name").Where("id <> ?", excludeID).Scan(&rows).Error; err != nil {
		return nil, err
	}
	matches := rows[:0]
	for _, r := range rows {
		if accountNameKey(r.Name) == key {
			matches = append(matches, r)
		}
	}
	sort.Slice(matches, func(i, j int) bool { return matches[i].Id < matches[j].Id })
	return matches, nil
}

// ensureAccountNameAvailableTx must run inside the write transaction that stores
// the name; _txlock=immediate (SQLite) and advisory xact lock (PG) serialize it.
func ensureAccountNameAvailableTx(tx *gorm.DB, name string, excludeID int) error {
	if database.IsPostgresDB(tx) {
		if err := tx.Exec("SELECT pg_advisory_xact_lock(7281901)").Error; err != nil {
			return err
		}
	}
	matches, err := accountsWithNameKeyTx(tx, accountNameKey(name), excludeID)
	if err != nil || len(matches) == 0 {
		return err
	}
	if matches[0].Name == name {
		return common.NewError("account already exists:", name)
	}
	return common.NewError("account name", name, "conflicts with existing account", matches[0].Name,
		"("+formatAuditAccountKey(matches[0].Id)+")")
}

func mapAccountNameConflictErr(err error, name string) error {
	if err == nil {
		return nil
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23505" && strings.Contains(pgErr.ConstraintName, "client_accounts_name") {
		return common.NewError("account already exists:", name)
	}
	return err
}

func formatAccountIDList(ids []int) string {
	keys := make([]string, len(ids))
	for i, id := range ids {
		keys[i] = formatAuditAccountKey(id)
	}
	return strings.Join(keys, ", ")
}
