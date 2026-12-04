package gateway

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"

	"github.com/jackc/pgx/v5"
)

// A consumer confirms durability in its own store. Worker ACKs alone do not release output.
// Replaying a lost reply succeeds even after the underlying transport file has been collected.
func (a *API) consumeResults(w http.ResponseWriter, r *http.Request) {
	if !a.admin(w, r) {
		return
	}
	var input struct {
		Jobs []string `json:"job_ids"`
	}
	if !a.decode(w, r, &input) {
		return
	}
	for _, id := range input.Jobs {
		if !uuidPattern.MatchString(id) {
			fail(w, ErrInvalid)
			return
		}
	}
	accepted, err := a.Store.consumeResults(r.Context(), input.Jobs)
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"job_ids": accepted})
}

func (s *Store) consumeResults(ctx context.Context, ids []string) ([]string, error) {
	tx, e := s.Pool.Begin(ctx)
	if e != nil {
		return nil, e
	}
	defer tx.Rollback(ctx)
	// Only explicitly referenced artifacts of the accepted result are eligible.
	// Other uploads (including stale attempts) remain independently readable.
	jobs := s.table("results")
	var found []string
	e = tx.QueryRow(ctx, `SELECT ARRAY(SELECT r.job_id::text FROM `+jobs+` r JOIN `+s.table("jobs")+` j ON j.id=r.job_id WHERE r.job_id=ANY($1::uuid[]) AND r.status='succeeded' ORDER BY j.id FOR UPDATE OF j)`, ids).Scan(&found)
	if e != nil {
		return nil, e
	}
	_, e = tx.Exec(ctx, `UPDATE `+s.table("artifact_uploads")+` u SET consumed=true FROM `+jobs+` r
 WHERE r.job_id=ANY($1::uuid[]) AND r.job_id=u.job_id AND r.attempt_id=u.attempt_id AND u.status='sealed' AND NOT u.consumed
 AND (u.id::text=ANY(r.artifact_ids) OR u.id::text=r.result#>>'{artifact,artifact_id}')
 AND NOT EXISTS(SELECT 1 FROM `+s.table("candidates")+` c WHERE c.job_id=r.job_id AND u.id::text=ANY(c.artifact_ids))
 AND NOT EXISTS(SELECT 1 FROM `+s.table("effects")+` f WHERE f.job_id=r.job_id AND u.id::text=ANY(f.artifact_ids))
 AND NOT EXISTS(SELECT 1 FROM `+s.table("effect_candidates")+` f WHERE f.job_id=r.job_id AND u.id::text=ANY(f.artifact_ids))`, found)
	if e != nil {
		return nil, e
	}
	return found, tx.Commit(ctx)
}

// Publication and final unlink of identical bytes share a transaction-scoped lock.
// Assembly and hashing run before the lock, retaining their own staging files.
func (s *Store) publishArtifact(ctx context.Context, tx pgx.Tx, stage stagedArtifact) error {
	if _, e := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1,0))", stage.sha); e != nil {
		return e
	}
	return s.Artifacts.promoteObject(ctx, stage)
}

func (s *Store) collectConsumed(ctx context.Context) (int, error) {
	if s.Artifacts == nil {
		return 0, nil
	}
	tx, e := s.Pool.Begin(ctx)
	if e != nil {
		return 0, e
	}
	defer tx.Rollback(ctx)
	uploads := s.table("artifact_uploads")
	rows, e := tx.Query(ctx, `SELECT u.id::text,u.blob_sha256 FROM `+uploads+` u WHERE consumed AND chunks_cleaned AND NOT collected ORDER BY u.blob_sha256,u.id LIMIT 2048 FOR UPDATE SKIP LOCKED`)
	if e != nil {
		return 0, e
	}
	var ids, hashes []string
	for rows.Next() {
		var id, sha string
		if e = rows.Scan(&id, &sha); e != nil {
			rows.Close()
			return 0, e
		}
		if !validSHA(sha) {
			rows.Close()
			return 0, ErrInvalid
		}
		ids = append(ids, id)
		hashes = append(hashes, sha)
	}
	rows.Close()
	if e = rows.Err(); e != nil || len(ids) == 0 {
		return 0, e
	}
	// Lock in a stable order even if multiple gateways are draining the backlog.
	_, e = tx.Exec(ctx, `SELECT pg_advisory_xact_lock(k) FROM (SELECT DISTINCT hashtextextended(h,0) k FROM unnest($1::text[]) h ORDER BY k) locks`, hashes)
	if e != nil {
		return 0, e
	}
	rows, e = tx.Query(ctx, `SELECT DISTINCT h FROM unnest($1::text[]) h WHERE NOT EXISTS (SELECT 1 FROM `+uploads+` u WHERE u.blob_sha256=h AND status='sealed' AND (NOT consumed OR NOT chunks_cleaned))`, hashes)
	if e != nil {
		return 0, e
	}
	dirs := map[string]bool{}
	for rows.Next() {
		var sha string
		if e = rows.Scan(&sha); e != nil {
			rows.Close()
			return 0, e
		}
		name := s.Artifacts.objectPath(sha)
		if e = os.Remove(name); e != nil && !errors.Is(e, os.ErrNotExist) {
			rows.Close()
			return 0, e
		}
		dirs[filepath.Dir(name)] = true
	}
	rows.Close()
	if e = rows.Err(); e != nil {
		return 0, e
	}
	for dir := range dirs {
		if e = syncArtifactDir(dir); e != nil {
			return 0, e
		}
	}
	_, e = tx.Exec(ctx, `UPDATE `+uploads+` SET collected=true WHERE id=ANY($1::uuid[])`, ids)
	if e != nil {
		return 0, e
	}
	return len(ids), tx.Commit(ctx)
}
