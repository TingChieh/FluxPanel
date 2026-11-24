package service

import (
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"unicode"
	"unicode/utf16"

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

// Catches the Turkic dot removal running after the final NFKC: İ+U+0301 keyed
// as i+U+0301 while í stayed U+00ED, so both names could be stored.
func TestAccountNameKeyRecomposesAfterTurkicDotRemoval(t *testing.T) {
	equal := []struct{ name, a, b string }{
		{"dotted capital I plus acute vs precomposed", "\u0130\u0301", "\u00ed"},
		{"i plus combining acute vs precomposed", "i\u0301", "\u00ed"},
		{"dotted capital I plus acute vs i plus acute", "\u0130\u0301zmir", "i\u0301ZMIR"},
		{"dotless i plus acute vs precomposed", "\u0131\u0301", "\u00ed"},
		{"dotless i plus dot above vs i", "\u0131\u0307", "i"},
		{"doubled dot above on dotted capital I", "\u0130\u0307", "i"},
		{"dot below reorders before dot above", "\u0130\u0323", "\u1ecb"},
	}
	for _, tc := range equal {
		t.Run(tc.name, func(t *testing.T) {
			if ka, kb := accountNameKey(tc.a), accountNameKey(tc.b); ka != kb {
				t.Fatalf("accountNameKey(%+q) = %+q, accountNameKey(%+q) = %+q; want equal", tc.a, ka, tc.b, kb)
			}
		})
	}
	distinct := [][2]string{{"\u00ed", "i"}, {"i\u0301\u0307", "\u00ed"}, {"\u00c9quipe", "Equipe"}}
	for _, pair := range distinct {
		if accountNameKey(pair[0]) == accountNameKey(pair[1]) {
			t.Errorf("accountNameKey(%+q) == accountNameKey(%+q); accents must not be stripped", pair[0], pair[1])
		}
	}
	for _, tc := range equal {
		for _, in := range []string{tc.a, tc.b} {
			if k := accountNameKey(in); accountNameKey(k) != k {
				t.Errorf("accountNameKey not idempotent for %+q: %+q then %+q", in, k, accountNameKey(k))
			}
		}
	}
}

// Catches 222 scalars keyed unstably: x/text Fold flips Cherokee U+13A0/U+AB70 on
// every call, and NFKC's leading space (U+00A8 -> " \u0308") was trimmed only on rekey.
func TestAccountNameKeyIsIdempotentForEveryScalar(t *testing.T) {
	t.Parallel()
	unstable := 0
	for r := rune(0); r <= unicode.MaxRune; r++ {
		if utf16.IsSurrogate(r) {
			continue
		}
		k := accountNameKey(string(r))
		if again := accountNameKey(k); again != k {
			if unstable++; unstable <= 5 {
				t.Errorf("accountNameKey(%U) = %+q, rekeyed %+q", r, k, again)
			}
		}
	}
	if unstable > 0 {
		t.Fatalf("%d scalars have a non-idempotent account-name key", unstable)
	}
}

// Catches simple-case-fold orbits keyed apart: Cherokee capitals and small
// letters (U+13A0/U+AB70, U+13F0/U+13F8) each got the other's code point.
func TestAccountNameKeyMergesEverySimpleCaseFoldOrbit(t *testing.T) {
	t.Parallel()
	split := 0
	for r := rune(0); r <= unicode.MaxRune; r++ {
		k := accountNameKey(string(r))
		for o := unicode.SimpleFold(r); o != r; o = unicode.SimpleFold(o) {
			if ko := accountNameKey(string(o)); ko != k {
				if split++; split <= 5 {
					t.Errorf("accountNameKey(%U) = %+q, accountNameKey(%U) = %+q; want equal", r, k, o, ko)
				}
			}
		}
	}
	if split > 0 {
		t.Fatalf("%d case-fold orbit members keyed apart", split)
	}
}

func TestAccountNameKeyCherokeeAndSpacingMarkStrings(t *testing.T) {
	equal := []struct{ name, a, b string }{
		{"Cherokee capital vs small", "\u13a0", "\uab70"},
		{"Cherokee U+13F0 vs U+13F8", "\u13f0", "\u13f8"},
		{"mixed-case Cherokee word", "\u13a3\uab83\u13a9", "\uab73\u13b3\uab79"},
		{"spacing diaeresis vs its NFKC form", "\u00a8", " \u0308"},
		{"spacing diaeresis after a letter", "a\u00a8", "A \u0308"},
		{"Greek ypogegrammeni spacing form", "\u037a", "\u03b9"},
	}
	for _, tc := range equal {
		t.Run(tc.name, func(t *testing.T) {
			ka, kb := accountNameKey(tc.a), accountNameKey(tc.b)
			if ka != kb {
				t.Fatalf("accountNameKey(%+q) = %+q, accountNameKey(%+q) = %+q; want equal", tc.a, ka, tc.b, kb)
			}
			if again := accountNameKey(ka); again != ka {
				t.Fatalf("accountNameKey(%+q) = %+q, rekeyed %+q", tc.a, ka, again)
			}
		})
	}
	if accountNameKey("\u13a0") == accountNameKey("\u13a1") {
		t.Fatal("distinct Cherokee letters share a key")
	}
}

// Catches a second account sharing a Cherokee key: "\u13a0" keyed as U+AB70 and
// "\uab70" as U+13A0, so the create-time collision scan never matched.
func TestAccountCreateRejectsCherokeeCaseVariant(t *testing.T) {
	dbtest.InitDB(t, filepath.Join(t.TempDir(), "x-ui.db"))
	svc := &AccountService{}
	if _, err := svc.Create(ClientAccountMutation{Name: "\u13a0\u13a1"}); err != nil {
		t.Fatal(err)
	}
	_, err := svc.Create(ClientAccountMutation{Name: "\uab70\uab71"})
	want := "account name \uab70\uab71 conflicts with existing account \u13a0\u13a1 (account/1)\n"
	if err == nil || err.Error() != want {
		t.Fatalf("Create(Cherokee small variant) err = %v, want %q", err, want)
	}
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
		{"Turkish dotted I plus acute vs precomposed", "\u00edzmir", "\u0130\u0301zmir"},
		{"precomposed vs Turkish dotted I plus acute", "\u0130\u0301zmir", "\u00cdZMIR"},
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

// Catches a rename to İ+U+0301 slipping past an existing í: the Turkic dot
// removal left i+U+0301 uncomposed, so the keys differed.
func TestAccountUpdateRejectsRenameIntoTurkicDottedIAccentCollision(t *testing.T) {
	dbtest.InitDB(t, filepath.Join(t.TempDir(), "x-ui.db"))
	svc := &AccountService{}
	first, err := svc.Create(ClientAccountMutation{Name: "\u00edzmir"})
	if err != nil {
		t.Fatal(err)
	}
	second, err := svc.Create(ClientAccountMutation{Name: "other"})
	if err != nil {
		t.Fatal(err)
	}
	_, _, err = svc.Update(nil, nil, second.Id, ClientAccountMutation{Name: "\u0130\u0301zmir"})
	want := fmt.Sprintf("account name \u0130\u0301zmir conflicts with existing account \u00edzmir (account/%d)\n", first.Id)
	if err == nil || err.Error() != want {
		t.Fatalf("Update(rename into collision) err = %v, want %q", err, want)
	}
	if got := accountNames(t); strings.Join(got, ",") != "\u00edzmir,other" {
		t.Fatalf("accounts after rejected rename = %q", got)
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

// Catches import keying İ+U+0301 apart from an existing í: it created a second
// colliding account, and with two legacy rows it attached to one silently.
func TestPortableImportTurkicDottedIAccentAttachesOrRejectsAmbiguity(t *testing.T) {
	dbtest.InitDB(t, filepath.Join(t.TempDir(), "x-ui.db"))
	db := database.GetDB()
	existing := model.ClientAccount{Name: "\u00edzmir", Enable: true}
	if err := db.Create(&existing).Error; err != nil {
		t.Fatal(err)
	}
	seedPortableTarget(t, "child-a")
	items := []ClientCreatePayload{{
		Client:  model.Client{Email: "child-a"},
		Account: &ClientAccountPortable{Name: "\u0130\u0301ZMIR", Enable: true},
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

	legacy := model.ClientAccount{Name: "\u0130\u0301zmir", Enable: true}
	if err := db.Create(&legacy).Error; err != nil {
		t.Fatal(err)
	}
	seedPortableTarget(t, "child-b")
	items[0].Client.Email = "child-b"
	items[0].Account.Name = "\u00cdzmir"
	err := db.Transaction(func(tx *gorm.DB) error {
		return applyPortableAccountsTx(tx, items, []int{0})
	})
	want := fmt.Sprintf("account name \u00cdzmir is ambiguous: matches account/%d, account/%d; rename one account first\n", existing.Id, legacy.Id)
	if err == nil || err.Error() != want {
		t.Fatalf("import into legacy collision err = %v, want %q", err, want)
	}
	if got := portableAccountOf(t, "child-b"); got != 0 {
		t.Fatalf("child-b attached to account %d despite ambiguity", got)
	}
}

// Catches a backup of two historically colliding accounts (NFC/NFD Équipe) restored
// into an empty DB binding both clients to account/1: the import-local cache merged them.
func TestPortableRoundTripRejectsHistoricallyCollidingAccounts(t *testing.T) {
	dbtest.InitDB(t, filepath.Join(t.TempDir(), "src.db"))
	ResetTrafficLedgerForTest()
	t.Cleanup(ResetTrafficLedgerForTest)
	installRecordingRuntime(t, &recordingLocalRuntime{})
	clientSvc, inboundSvc := &ClientService{}, &InboundService{}
	ib := seedSS2022Inbound(t, 20002, "inbound-20002", testSSKeyA)
	owners := []struct{ email, password, account string }{
		{"nfc-child", testSSKeyC, "\u00c9quipe"},
		{"nfd-child", testClientSSKey, "E\u0301quipe"},
	}
	for _, o := range owners {
		if _, err := clientSvc.Create(inboundSvc, &ClientCreatePayload{
			InboundIds: []int{ib.Id},
			Client:     model.Client{Email: o.email, Password: o.password, Enable: true},
		}); err != nil {
			t.Fatalf("create %s: %v", o.email, err)
		}
		acc := model.ClientAccount{Name: o.account, Enable: true}
		if err := database.GetDB().Create(&acc).Error; err != nil {
			t.Fatal(err)
		}
		if err := database.GetDB().Model(&model.ClientRecord{}).Where("email = ?", o.email).
			Update("account_id", acc.Id).Error; err != nil {
			t.Fatal(err)
		}
	}
	exported, err := clientSvc.ExportAll()
	if err != nil {
		t.Fatalf("ExportAll: %v", err)
	}
	raw, err := json.Marshal(exported)
	if err != nil {
		t.Fatal(err)
	}

	dbtest.InitDB(t, filepath.Join(t.TempDir(), "dst.db"))
	dstIb := seedSS2022Inbound(t, 20002, "inbound-20002", testSSKeyA)
	var items []ClientCreatePayload
	if err := json.Unmarshal(raw, &items); err != nil {
		t.Fatal(err)
	}
	for i := range items {
		items[i].InboundIds = []int{dstIb.Id}
	}
	_, _, err = clientSvc.ImportClients(inboundSvc, items)
	want := "account name E\u0301quipe conflicts with account \u00c9quipe earlier in this import; rename one account first\n"
	if err == nil || err.Error() != want {
		t.Fatalf("ImportClients err = %v, want %q", err, want)
	}
	if got := accountNames(t); len(got) != 0 {
		t.Fatalf("accounts after rejected import = %q, want none", got)
	}
	var clients int64
	if err := database.GetDB().Model(&model.ClientRecord{}).Count(&clients).Error; err != nil {
		t.Fatal(err)
	}
	if clients != 0 {
		t.Fatalf("clients after rejected import = %d, want 0", clients)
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
