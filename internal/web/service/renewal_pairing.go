package service

import (
	"gorm.io/gorm"

	"github.com/TingChieh/FluxPanel/internal/database"
	lc "github.com/TingChieh/FluxPanel/internal/lifecycle"
	"github.com/TingChieh/FluxPanel/internal/util/wirecodec"
)

// PairTarget is the operator step that provisions one peer on this panel: it
// records which node a target ID names and a single-use nonce the peer must
// present. It grants no authority and activates nothing.
func PairTarget(nodeID int, targetID, authorityID string, epoch int64, nonce string, nowMS int64) error {
	if nodeID <= 0 || epoch <= 0 || nonce == "" || !lc.ValidID(targetID) || !lc.ValidID(authorityID) || targetID == authorityID {
		return errRenewalInvalid
	}
	db := database.GetDB()
	return db.Transaction(func(tx *gorm.DB) error {
		res := tx.Exec(`INSERT INTO master_peer(target_id,node_id,authority_id,epoch,nonce_hash,nonce_deadline_ms,enrolled)
	 VALUES(?,?,?,?,?,?,false)
	 ON CONFLICT(target_id) DO UPDATE SET node_id=excluded.node_id,authority_id=excluded.authority_id,epoch=excluded.epoch,
	 nonce_hash=excluded.nonce_hash,nonce_deadline_ms=excluded.nonce_deadline_ms,enrolled=false WHERE excluded.epoch>master_peer.epoch`,
			targetID, nodeID, authorityID, epoch, wirecodec.Sha256Hex([]byte(nonce)), nowMS+600000)
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected != 1 {
			return lc.ErrConflict
		}
		if err := tx.Exec("DELETE FROM master_lease WHERE target_id=?", targetID).Error; err != nil {
			return err
		}
		return tx.Exec("DELETE FROM desired_inbound WHERE target_id=?", targetID).Error
	})
}

// PairAuthority is the matching operator step on the replica panel: it creates
// the prepaired fence the peer must enroll against.
func PairAuthority(authorityID, targetID string, epoch int64, authKind string, apiTokenID *int64, certSHA256 *string, nonce string, nowMS int64) error {
	if epoch <= 0 || nonce == "" || !lc.ValidID(targetID) || !lc.ValidID(authorityID) || targetID == authorityID {
		return errRenewalInvalid
	}
	return database.GetDB().Transaction(func(tx *gorm.DB) error {
		res := tx.Exec(`INSERT INTO replica_fence(authority_id,target_id,auth_kind,api_token_id,mtls_cert_sha256,pairing_state,nonce_hash,nonce_deadline_ms,epoch,mode,protocol,boot_id,highest_versions,enrollment_result)
	 VALUES(?,?,?,?,?,'prepaired',?,?,?,'seeded','client-lifecycle-v1','','{}',NULL)
ON CONFLICT(authority_id,target_id) DO UPDATE SET auth_kind=excluded.auth_kind,api_token_id=excluded.api_token_id,mtls_cert_sha256=excluded.mtls_cert_sha256,
pairing_state='prepaired',nonce_hash=excluded.nonce_hash,nonce_deadline_ms=excluded.nonce_deadline_ms,epoch=excluded.epoch,mode='seeded',boot_id='',enrollment_result=NULL
WHERE replica_fence.pairing_state='fenced' AND excluded.epoch>replica_fence.epoch`,
			authorityID, targetID, authKind, apiTokenID, certSHA256, wirecodec.Sha256Hex([]byte(nonce)), nowMS+600000, epoch)
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected != 1 {
			return lc.ErrConflict
		}
		return resetReplicaGrants(tx, authorityID, targetID)
	})
}

// resetReplicaGrants withdraws every grant of the closed epoch and restarts its
// lease sequences, as PairTarget does on the master. The fence refuses replays.
func resetReplicaGrants(tx *gorm.DB, authorityID, targetID string) error {
	if err := tx.Exec(`UPDATE replica_inbound SET runtime_status='pending' WHERE authority_id=? AND target_id=? AND inbound_id IN
	 (SELECT inbound_id FROM replica_link WHERE authority_id=? AND target_id=? AND cutoff_ms>0)`, authorityID, targetID, authorityID, targetID).Error; err != nil {
		return err
	}
	if database.IsPostgresDB(tx) {
		return tx.Exec(`UPDATE replica_link SET lease_seq=0,cutoff_ms=0,issued_ms=0,status=(status::jsonb - 'grant')::text
	 WHERE authority_id=? AND target_id=?`, authorityID, targetID).Error
	}
	return tx.Exec(`UPDATE replica_link SET lease_seq=0,cutoff_ms=0,issued_ms=0,status=json_remove(status,'$.grant')
	 WHERE authority_id=? AND target_id=?`, authorityID, targetID).Error
}

// TargetPeer resolves which node a provisioned target names, and the pairing
// that holds for it, in one read. The peer's boot is left empty.
func TargetPeer(targetID string) (int, lc.LifecyclePeer, error) {
	var row struct {
		NodeID      int    `gorm:"column:node_id"`
		AuthorityID string `gorm:"column:authority_id"`
		Epoch       int64  `gorm:"column:epoch"`
	}
	if err := database.GetDB().Raw("SELECT node_id,authority_id,epoch FROM master_peer WHERE target_id=?", targetID).Scan(&row).Error; err != nil {
		return 0, lc.LifecyclePeer{}, err
	}
	if row.NodeID <= 0 {
		return 0, lc.LifecyclePeer{}, errRenewalInvalid
	}
	return row.NodeID, lc.LifecyclePeer{V: 1, AuthorityID: row.AuthorityID, Epoch: decimalInt(row.Epoch), TargetID: targetID}, nil
}

// ProvisionedTargets lists every target this panel may dispatch to.
func ProvisionedTargets() ([]string, error) {
	var targets []string
	err := database.GetDB().Raw("SELECT target_id FROM master_peer ORDER BY target_id").Scan(&targets).Error
	return targets, err
}
