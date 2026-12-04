package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
)

func TestConsumedFilesRequireConsumerAndLastReference(t *testing.T) {
	ctx := context.Background()
	s, j, _ := artifactFixture(t)
	const worker = "stream-worker"
	data := []byte("identical transport from independent jobs")
	sha := fmt.Sprintf("%x", sha256.Sum256(data))
	put := func(job *ClaimedJob) ArtifactReceipt {
		ref, e := s.PutSealedArtifact(ctx, job.ID, CreateArtifact{AttemptIdentity: identity(job, worker), Key: "output"}, int64(len(data)), sha, bytes.NewReader(data))
		must(t, e)
		return ref
	}
	finish := func(job *ClaimedJob, ref ArtifactReceipt) {
		_, e := s.Complete(ctx, job.ID, Complete{WorkerID: worker, AttemptID: job.AttemptID, FencingToken: job.FencingToken, Status: "succeeded", Result: []byte("{}"), ArtifactIDs: []string{ref.ArtifactID}})
		must(t, e)
	}
	ref := put(j)
	ack, e := s.consumeResults(ctx, []string{j.ID})
	must(t, e)
	if len(ack) != 0 {
		t.Fatal("uncommitted job released")
	}
	finish(j, ref)
	enqueue(t, s, "network.http", "other")
	other, e := s.Claim(ctx, worker, []string{"network.http"})
	must(t, e)
	ref2 := put(other)
	ack, e = s.consumeResults(ctx, []string{j.ID})
	must(t, e)
	if len(ack) != 1 {
		t.Fatal(ack)
	}
	n, e := s.collectConsumed(ctx)
	must(t, e)
	if n != 1 {
		t.Fatal(n)
	}
	f, _, e := s.OpenArtifact(ctx, ref2.ArtifactID)
	must(t, e)
	f.Close()
	if _, _, e = s.OpenArtifact(ctx, ref.ArtifactID); !errors.Is(e, ErrNotFound) {
		t.Fatal(e)
	}
	finish(other, ref2)
	_, e = s.consumeResults(ctx, []string{other.ID})
	must(t, e)
	_, e = s.collectConsumed(ctx)
	must(t, e)
	if _, e = os.Stat(s.Artifacts.objectPath(sha)); !os.IsNotExist(e) {
		t.Fatal("unreferenced bytes remain", e)
	}
	ack, e = s.consumeResults(ctx, []string{j.ID, other.ID})
	must(t, e)
	if len(ack) != 2 {
		t.Fatal(ack)
	}
	enqueue(t, s, "network.http", "later")
	later, e := s.Claim(ctx, worker, []string{"network.http"})
	must(t, e)
	last := put(later)
	f, _, e = s.OpenArtifact(ctx, last.ArtifactID)
	must(t, e)
	f.Close()
}

func TestReleaseKeepsEffectReplayAndRequiresConsumerCredential(t *testing.T) {
	ctx := context.Background()
	s, job, token := artifactFixture(t)
	const worker = "stream-worker"
	execution := newID()
	cmd, err := s.BeginEffect(ctx, job.ID, "call", beginEffect(job, worker, execution, `{"method":"GET","url":"https://example.test/receipt"}`))
	must(t, err)
	body := []byte("durable replay for an effect")
	ref, err := s.PutSealedArtifact(ctx, job.ID, CreateArtifact{AttemptIdentity: identity(job, worker), Key: "response"}, int64(len(body)), fmt.Sprintf("%x", sha256.Sum256(body)), bytes.NewReader(body))
	must(t, err)
	finish := finishEffect(job, worker, execution, cmd.RequestSHA256)
	finish.ArtifactIDs = []string{ref.ArtifactID}
	_, err = s.FinishEffect(ctx, job.ID, "call", finish)
	must(t, err)
	_, err = s.Complete(ctx, job.ID, Complete{WorkerID: worker, AttemptID: job.AttemptID, FencingToken: job.FencingToken, Status: "succeeded", Result: []byte("{}"), ArtifactIDs: []string{ref.ArtifactID}})
	must(t, err)
	handler := (&API{Store: s, AdminToken: "consumer"}).Handler()
	post := func(credential, id string) int {
		req := httptest.NewRequest(http.MethodPost, "/v1/admin/results/consumed", bytes.NewBufferString(fmt.Sprintf(`{"job_ids":[%q]}`, id)))
		req.Header.Set("Authorization", "Bearer "+credential)
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, req)
		return response.Code
	}
	if status := post(token, job.ID); status != http.StatusUnauthorized {
		t.Fatalf("worker released output: %d", status)
	}
	if status := post("consumer", "broken"); status != http.StatusBadRequest {
		t.Fatalf("invalid id: %d", status)
	}
	if status := post("consumer", job.ID); status != http.StatusOK {
		t.Fatalf("consumer: %d", status)
	}
	n, err := s.collectConsumed(ctx)
	must(t, err)
	if n != 0 {
		t.Fatal("collected effect replay", n)
	}
	f, _, err := s.OpenArtifact(ctx, ref.ArtifactID)
	must(t, err)
	f.Close()
}
