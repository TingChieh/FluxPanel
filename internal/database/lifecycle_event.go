package database

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"

	"gorm.io/gorm"
)

var ErrLifecycleConflict = errors.New("conflicting lifecycle command or stale revision")

// Request is the complete immutable operator intent, including its field mask.
// Actor comes from authentication, never from a request body.
type LifecycleCommand struct {
	AuthorityID                              string
	Epoch                                    int64
	CommandID, ContractID, ClientID, Actor   string
	ExpectedRevision, ExpectedMemberRevision int64
	Request                                  json.RawMessage
}

type LifecycleEvent struct {
	AtMS                  int64
	Before, After, Result string
	OldPeriod             *int64 // Non-nil only for a committed purchase.
}

func (c LifecycleCommand) digest() (string, error) {
	for _, s := range []string{c.AuthorityID, c.ContractID, c.CommandID, c.Actor} {
		if s == "" || strings.TrimSpace(s) != s {
			return "", ErrLifecycleConflict
		}
	}
	if c.Epoch <= 0 || c.ExpectedRevision <= 0 || c.ExpectedMemberRevision < 0 || (c.ClientID == "") != (c.ExpectedMemberRevision == 0) || strings.TrimSpace(c.ClientID) != c.ClientID {
		return "", ErrLifecycleConflict
	}
	var intent struct {
		Mask []string `json:"mask"`
	}
	if json.Unmarshal(c.Request, &intent) != nil || len(intent.Mask) == 0 {
		return "", ErrLifecycleConflict
	}
	seen := map[string]bool{}
	for _, field := range intent.Mask {
		if field == "" || strings.TrimSpace(field) != field || seen[field] {
			return "", ErrLifecycleConflict
		}
		seen[field] = true
	}
	raw, err := json.Marshal(c)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

// Check and Append belong to the caller's single serialized transaction.
// A non-nil result ends the command before any decision or side effect.
func (c LifecycleCommand) Check(tx *gorm.DB, revision, memberRevision int64) (json.RawMessage, error) {
	digest, err := c.digest()
	if err != nil {
		return nil, err
	}
	var saved struct{ RequestHash, Result string }
	row := tx.Raw("SELECT request_hash,result FROM lifecycle_event WHERE authority_id=? AND epoch=? AND command_id=?", c.AuthorityID, c.Epoch, c.CommandID).Scan(&saved)
	if row.Error != nil {
		return nil, row.Error
	}
	if row.RowsAffected != 0 {
		if saved.RequestHash != digest {
			return nil, ErrLifecycleConflict
		}
		return json.RawMessage(saved.Result), nil
	}
	if c.ExpectedRevision != revision || c.ExpectedMemberRevision != memberRevision {
		return nil, ErrLifecycleConflict
	}
	return nil, nil
}

func (c LifecycleCommand) Append(tx *gorm.DB, e LifecycleEvent) error {
	digest, err := c.digest()
	if err != nil {
		return err
	}
	return tx.Exec(`INSERT INTO lifecycle_event
 (authority_id,epoch,command_id,contract_id,client_id,request_hash,actor,expected_revision,expected_member_revision,event_ms,before_state,after_state,result,old_period)
 VALUES(?,?,?,?,NULLIF(?,''),?,?,?,NULLIF(?,0),?,?,?,?,?)`, c.AuthorityID, c.Epoch, c.CommandID, c.ContractID, c.ClientID, digest, c.Actor, c.ExpectedRevision, c.ExpectedMemberRevision, e.AtMS, e.Before, e.After, e.Result, e.OldPeriod).Error
}
