# Releasing delivered results

A consumer with administrative access may release the transport copy after committing the complete result in its own durable store. Record the job ID in a delivery outbox in that same transaction. A successful worker completion alone keeps the output available for download.

Send `POST /v1/admin/results/consumed` with the existing admin bearer credential and a JSON body such as `{"job_ids":["016631da-7b67-4892-ab67-3ac448544d03"]}`. The response lists the successful job IDs acknowledged by the gateway. Remove just those IDs from the consumer outbox. Retry on an interrupted response. Repeating an acknowledgement returns the job ID even after collection. A consumer sharing results with other readers must first arrange their durable handoff.

Acknowledged output references stop serving bytes. Background maintenance reclaims a content-addressed file once its last live upload releases it. The original job, result and upload receipts stay queryable. References from independent attempts, side effects and pending candidates keep their content. Operators can check the backlog by counting uploads with `consumed AND NOT collected`; a successful collection of a shared upload may reclaim zero bytes.
