package gateway

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5"
)

// A worker can retrieve its own signed policy only in its normal authenticated
// heartbeat. Neither worker inventories nor publisher receipts contain routes.
type routeEnvelope struct {
	Payload   string `json:"payload"`
	Signature string `json:"signature"`
}
type routeReceipt struct {
	Revision string `json:"revision"`
	Applied  bool   `json:"applied"`
	Eligible int    `json:"eligible"`
}

func (s *Store) initRoutePolicies(ctx context.Context) error {
	_, err := s.Pool.Exec(ctx, `CREATE TABLE IF NOT EXISTS `+s.table("route_policies")+`(
 worker_id text PRIMARY KEY REFERENCES `+s.table("workers")+`(id) ON DELETE CASCADE,
 revision text NOT NULL, payload text NOT NULL, signature text NOT NULL,
 issued_ms bigint NOT NULL, expires_ms bigint NOT NULL, eligible integer NOT NULL DEFAULT -1,
 acknowledged_at timestamptz)`)
	return err
}
func (a *API) routePolicy(w http.ResponseWriter, r *http.Request) {
	if !a.admin(w, r) {
		return
	}
	table := a.Store.table("route_policies")
	id := r.PathValue("id")
	ctx := r.Context()
	var receipt routeReceipt
	if r.Method == http.MethodPut {
		var env routeEnvelope
		if !a.decode(w, r, &env) {
			return
		}
		var data struct {
			Worker   string            `json:"worker_id"`
			Issued   int64             `json:"issued_ms"`
			Expires  int64             `json:"expires_ms"`
			Verified []json.RawMessage `json:"verified"`
		}
		sig, err := base64.StdEncoding.DecodeString(env.Signature)
		if err != nil || len(sig) == 0 || json.Unmarshal([]byte(env.Payload), &data) != nil ||
			data.Worker != id || data.Issued <= 0 || data.Issued >= data.Expires ||
			data.Expires <= time.Now().UnixMilli() || data.Verified == nil {
			fail(w, ErrInvalid)
			return
		}
		hash := sha256.Sum256([]byte(env.Payload))
		rev := hex.EncodeToString(hash[:])
		_, err = a.Store.Pool.Exec(ctx, `INSERT INTO `+table+` AS current_policy (worker_id,revision,payload,signature,issued_ms,expires_ms)
    VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT(worker_id) DO UPDATE SET
    revision=excluded.revision,payload=excluded.payload,signature=excluded.signature,
    issued_ms=excluded.issued_ms,expires_ms=excluded.expires_ms,eligible=-1,acknowledged_at=NULL
    WHERE current_policy.issued_ms < excluded.issued_ms`, id, rev, env.Payload, env.Signature, data.Issued, data.Expires)
		if err != nil {
			fail(w, err)
			return
		}
	}
	err := a.Store.Pool.QueryRow(ctx, `SELECT revision,eligible,acknowledged_at IS NOT NULL FROM `+table+` WHERE worker_id=$1 AND expires_ms>$2`, id, time.Now().UnixMilli()).Scan(&receipt.Revision, &receipt.Eligible, &receipt.Applied)
	if errors.Is(err, pgx.ErrNoRows) {
		receipt = routeReceipt{}
	} else if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, 200, receipt)
}

func (s *Store) syncRoutes(ctx context.Context, id string, raw json.RawMessage, response map[string]any) {
	var ack routeReceipt
	if len(raw) == 0 || json.Unmarshal(raw, &ack) != nil {
		return
	}
	// Policy delivery is optional. A transient policy error must not break leases.
	table := s.table("route_policies")
	var rev string
	var count int
	var envelope routeEnvelope
	err := s.Pool.QueryRow(ctx, `SELECT revision,eligible,CASE WHEN revision<>$2 THEN payload ELSE '' END,
 CASE WHEN revision<>$2 THEN signature ELSE '' END FROM `+table+` WHERE worker_id=$1 AND expires_ms>$3`, id, ack.Revision, time.Now().UnixMilli()).Scan(&rev, &count, &envelope.Payload, &envelope.Signature)
	if err != nil {
		return
	}
	response["route_revision"] = rev
	if rev != ack.Revision {
		response["route_policy"] = envelope
		return
	}
	if ack.Applied && ack.Eligible >= 0 && count != ack.Eligible {
		_, _ = s.Pool.Exec(ctx, `UPDATE `+table+` SET eligible=$3, acknowledged_at=clock_timestamp() WHERE worker_id=$1 AND revision=$2`, id, rev, ack.Eligible)
	}
}
