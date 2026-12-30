# Notes

**Team:** Shukurova Leila, Amangeldi Aisha

## How to run our image

From a checkout of the fork's `main` branch, run the following in Bash once
the publish job for that commit has finished.

```bash
export IMAGE="ghcr.io/ithilosta/cdc-lab2:$(git rev-parse HEAD)"
docker pull "$IMAGE"
docker compose up -d
curl http://127.0.0.1:8001/health
docker compose down
```

## Design decision

Each peer has its own FIFO outbox and retry worker. The HTTP handler records
the operation and queues replication before responding. A partition on one
channel leaves the other channel free to make progress. Sequence numbers let
the receiver recognize a retry when the original acknowledgment is lost. The
snapshot uses those same queues so a marker follows every earlier transfer
on its channel.

## Bug we found

In Part 2, node C displayed an answer from B while its link to A was cut and
A's question was still missing. The Part 3 test reproduced this by checking
C's log before healing the link. The fix adds the sender's delivered-message
counts and holds a message until those dependencies arrive. [Part 3 fix](https://github.com/ithilosta/cdc-lab2/commit/9bced23d30b984036a16ac2a5b176087ed018b50)
