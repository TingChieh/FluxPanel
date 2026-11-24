package service

import (
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/TingChieh/FluxPanel/internal/database"
	"github.com/TingChieh/FluxPanel/internal/database/dbtest"
	"github.com/TingChieh/FluxPanel/internal/database/model"
	"github.com/TingChieh/FluxPanel/internal/xray"

	"gorm.io/gorm"
)

func accountNames(t *testing.T) []string {
	t.Helper()
	var names []string
	if err := database.GetDB().Model(&model.ClientAccount{}).Order("id ASC").Pluck("name", &names).Error; err != nil {
		t.Fatal(err)
	}
	return names
}

// Catches SQLite's ASCII-only LOWER(name) letting Unicode case/normalization
// variants coexist, which made audit name lookups pick one account silently.
func TestAccountCreateRejectsCanonicalNameCollisions(t *testing.T) {
	cases := []struct {
		name     string
		existing string
		next     string
	}{
		{"latin accented case", "Équipe", "équipe"},
		{"upper accented vs lower", "équipe", "ÉQUIPE"},
		{"NFC vs NFD", "\u00c9quipe", "E\u0301quipe"},
		{"NFD upper vs NFC lower", "E\u0301QUIPE", "\u00e9quipe"},
		{"Turkish dotted capital I", "İstanbul", "istanbul"},
		{"Turkish dotless small i", "ıstanbul", "ISTANBUL"},
		{"German sharp s full fold", "Straße", "STRASSE"},
		{"Greek final sigma", "ΟΔΟΣ", "οδος"},
		{"fullwidth compatibility", "ＡＬＩＣＥ", "alice"},
		{"ligature compatibility", "ﬁnance", "FINANCE"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dbtest.InitDB(t, filepath.Join(t.TempDir(), "x-ui.db"))
			svc := &AccountService{}
			if _, err := svc.Create(ClientAccountMutation{Name: tc.existing}); err != nil {
				t.Fatalf("Create(%q): %v", tc.existing, err)
			}
			_, err := svc.Create(ClientAccountMutation{Name: tc.next})
			want := fmt.Sprintf("account name %s conflicts with existing account %s (account/1)\n", tc.next, tc.existing)
			if err == nil || err.Error() != want {
				t.Fatalf("Create(%q) err = %v, want %q", tc.next, err, want)
			}
			if got := accountNames(t); len(got) != 1 || got[0] != tc.existing {
				t.Fatalf("accounts = %q, want only %q", got, tc.existing)
			}
		})
	}
}

// Catches over-normalization: accents and distinct letters are not case.
func TestAccountCreateKeepsDistinctNamesThatOnlyLookAlikeWithoutCaseFolding(t *testing.T) {
	dbtest.InitDB(t, filepath.Join(t.TempDir(), "x-ui.db"))
	svc := &AccountService{}
	for _, name := range []string{"Équipe", "Equipe", "Ēquipe"} {
		if _, err := svc.Create(ClientAccountMutation{Name: name}); err != nil {
			t.Fatalf("Create(%q): %v", name, err)
		}
	}
	if got := accountNames(t); strings.Join(got, ",") != "Équipe,Equipe,Ēquipe" {
		t.Fatalf("accounts = %q", got)
	}
}

func TestAccountUpdateRejectsRenameIntoCanonicalCollisionButAllowsOwnVariant(t *testing.T) {
	dbtest.InitDB(t, filepath.Join(t.TempDir(), "x-ui.db"))
	svc := &AccountService{}
	first, err := svc.Create(ClientAccountMutation{Name: "Équipe"})
	if err != nil {
		t.Fatal(err)
	}
	second, err := svc.Create(ClientAccountMutation{Name: "other"})
	if err != nil {
		t.Fatal(err)
	}
	_, _, err = svc.Update(nil, nil, second.Id, ClientAccountMutation{Name: "E\u0301QUIPE"})
	want := fmt.Sprintf("account name E\u0301QUIPE conflicts with existing account Équipe (account/%d)\n", first.Id)
	if err == nil || err.Error() != want {
		t.Fatalf("Update(rename into collision) err = %v, want %q", err, want)
	}
	if got := accountNames(t); strings.Join(got, ",") != "Équipe,other" {
		t.Fatalf("accounts after rejected rename = %q", got)
	}
	if _, _, err := svc.Update(nil, nil, first.Id, ClientAccountMutation{Name: "ÉQUIPE"}); err != nil {
		t.Fatalf("Update(own case variant): %v", err)
	}
	if got := accountNames(t); strings.Join(got, ",") != "ÉQUIPE,other" {
		t.Fatalf("accounts after own rename = %q", got)
	}
}

// Catches check-then-insert outside a write transaction: callers pass the
// duplicate check before any inserts, so several variants win (~30%/attempt).
func TestAccountCreateConcurrentCanonicalVariantsOnlyOneWins(t *testing.T) {
	dbtest.InitDB(t, filepath.Join(t.TempDir(), "x-ui.db"))
	svc := &AccountService{}
	variants := []string{"Équipe", "équipe", "ÉQUIPE", "E\u0301quipe", "e\u0301quipe", "E\u0301QUIPE", "éQuipe", "ÉquipE"}
	const attempts, callersPerVariant = 20, 4
	for attempt := 0; attempt < attempts; attempt++ {
		if err := database.GetDB().Where("1 = 1").Delete(&model.ClientAccount{}).Error; err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		start := make(chan struct{})
		errs := make(chan error, len(variants)*callersPerVariant)
		for i := 0; i < callersPerVariant; i++ {
			for _, v := range variants {
				wg.Add(1)
				go func(name string) {
					defer wg.Done()
					<-start
					_, err := svc.Create(ClientAccountMutation{Name: name})
					errs <- err
				}(v)
			}
		}
		close(start)
		wg.Wait()
		close(errs)
		wins := 0
		for err := range errs {
			if err == nil {
				wins++
			} else if !strings.Contains(err.Error(), "conflicts with existing account") && !strings.HasPrefix(err.Error(), "account already exists:") {
				t.Fatalf("attempt %d: unexpected Create error: %v", attempt, err)
			}
		}
		if got := accountNames(t); wins != 1 || len(got) != 1 {
			t.Fatalf("attempt %d: wins = %d, accounts = %q; want exactly one", attempt, wins, got)
		}
	}
}

func seedPortableTarget(t *testing.T, email string) {
	t.Helper()
	rec := model.ClientRecord{Email: email, UUID: email + "-uuid", SubID: email + "-sub", Enable: true}
	if err := database.GetDB().Create(&rec).Error; err != nil {
		t.Fatal(err)
	}
}

func portableAccountOf(t *testing.T, email string) int {
	t.Helper()
	var rec model.ClientRecord
	if err := database.GetDB().Where("email = ?", email).First(&rec).Error; err != nil {
		t.Fatal(err)
	}
	if rec.AccountID == nil {
		return 0
	}
	return *rec.AccountID
}

// Catches portable import keying accounts by Go ToLower while querying SQLite
// LOWER(name): a Unicode case variant created a second colliding account.
func TestPortableImportAttachesToCanonicalAccountAndRejectsLegacyCollision(t *testing.T) {
	dbtest.InitDB(t, filepath.Join(t.TempDir(), "x-ui.db"))
	db := database.GetDB()
	existing := model.ClientAccount{Name: "Équipe", Enable: true}
	if err := db.Create(&existing).Error; err != nil {
		t.Fatal(err)
	}
	seedPortableTarget(t, "child-a")
	items := []ClientCreatePayload{{
		Client:  model.Client{Email: "child-a"},
		Account: &ClientAccountPortable{Name: "E\u0301QUIPE", Enable: true},
	}}
	if err := db.Transaction(func(tx *gorm.DB) error {
		return applyPortableAccountsTx(tx, items, []int{0})
	}); err != nil {
		t.Fatalf("applyPortableAccountsTx: %v", err)
	}
	if got := portableAccountOf(t, "child-a"); got != existing.Id {
		t.Fatalf("child-a account = %d, want existing %d", got, existing.Id)
	}
	if got := accountNames(t); len(got) != 1 {
		t.Fatalf("accounts = %q, want only the existing one", got)
	}

	legacy := model.ClientAccount{Name: "équipe", Enable: true}
	if err := db.Create(&legacy).Error; err != nil {
		t.Fatal(err)
	}
	seedPortableTarget(t, "child-b")
	items[0].Client.Email = "child-b"
	err := db.Transaction(func(tx *gorm.DB) error {
		return applyPortableAccountsTx(tx, items, []int{0})
	})
	want := fmt.Sprintf("account name E\u0301QUIPE is ambiguous: matches account/%d, account/%d; rename one account first\n", existing.Id, legacy.Id)
	if err == nil || err.Error() != want {
		t.Fatalf("import into legacy collision err = %v, want %q", err, want)
	}
	if got := portableAccountOf(t, "child-b"); got != 0 {
		t.Fatalf("child-b attached to account %d despite ambiguity", got)
	}
}

// Catches the restore guard using strings.EqualFold while import attaches by
// accountNameKey: re-importing "STRASSE" into "Straße" was refused as a move.
func TestAttributionRestoreGuardTreatsCanonicalNameAsSameAccount(t *testing.T) {
	dbtest.InitDB(t, filepath.Join(t.TempDir(), "x-ui.db"))
	ResetTrafficLedgerForTest()
	t.Cleanup(ResetTrafficLedgerForTest)
	db := database.GetDB()
	acc := model.ClientAccount{Name: "Straße", Enable: true}
	if err := db.Create(&acc).Error; err != nil {
		t.Fatal(err)
	}
	rec := model.ClientRecord{Email: "street-child", UUID: "u", SubID: "s", Enable: true, AccountID: &acc.Id}
	if err := db.Create(&rec).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Create(&xray.ClientTraffic{Email: "street-child", Up: 10, Enable: true}).Error; err != nil {
		t.Fatal(err)
	}
	if err := validateClientAttributionRestore(db, "street-child", &rec, "STRASSE", ""); err != nil {
		t.Fatalf("restore into canonical-equal account: %v", err)
	}
	err := validateClientAttributionRestore(db, "street-child", &rec, "Strasse-2", "")
	if !errors.Is(err, ErrLandingTagReassignmentWithHistory) {
		t.Fatalf("restore into another account err = %v, want ErrLandingTagReassignmentWithHistory", err)
	}
}

// Catches Update re-checking an unchanged legacy name: the second of two
// pre-existing colliding accounts could no longer have its quota edited.
func TestAccountUpdateLegacyCollisionAllowsNonNameEditsButNotNewCollidingName(t *testing.T) {
	dbtest.InitDB(t, filepath.Join(t.TempDir(), "x-ui.db"))
	db := database.GetDB()
	first := model.ClientAccount{Name: "Équipe", Enable: true}
	second := model.ClientAccount{Name: "équipe", Enable: true}
	for _, acc := range []*model.ClientAccount{&first, &second} {
		if err := db.Create(acc).Error; err != nil {
			t.Fatal(err)
		}
	}
	svc := &AccountService{}
	updated, _, err := svc.Update(nil, nil, second.Id, ClientAccountMutation{Name: "équipe", TotalGB: 42})
	if err != nil || updated.TotalGB != 42 {
		t.Fatalf("Update(unchanged legacy name) = %+v, %v; want TotalGB 42", updated, err)
	}
	_, _, err = svc.Update(nil, nil, second.Id, ClientAccountMutation{Name: "ÉQUIPE"})
	want := fmt.Sprintf("account name ÉQUIPE conflicts with existing account Équipe (account/%d)\n", first.Id)
	if err == nil || err.Error() != want {
		t.Fatalf("Update(new colliding variant) err = %v, want %q", err, want)
	}
	if _, _, err := svc.Update(nil, nil, second.Id, ClientAccountMutation{Name: "équipe-2"}); err != nil {
		t.Fatalf("Update(rename out of collision): %v", err)
	}
}
