package service

import (
	"sort"
	"strings"

	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/util/common"

	"golang.org/x/text/cases"
	"golang.org/x/text/unicode/norm"
	"gorm.io/gorm"
)

var turkicIReplacer = strings.NewReplacer("i\u0307", "i", "\u0131", "i")

// accountNameKey is the single uniqueness and lookup key for account names:
// NFKC + locale-free full case fold, with Turkic dotted/dotless i merged into i.
func accountNameKey(name string) string {
	folded := cases.Fold().String(norm.NFKC.String(strings.TrimSpace(name)))
	return turkicIReplacer.Replace(norm.NFKC.String(folded))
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
// the name; _txlock=immediate serializes it against concurrent creates/renames.
func ensureAccountNameAvailableTx(tx *gorm.DB, name string, excludeID int) error {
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

func formatAccountIDList(ids []int) string {
	keys := make([]string, len(ids))
	for i, id := range ids {
		keys[i] = formatAuditAccountKey(id)
	}
	return strings.Join(keys, ", ")
}
