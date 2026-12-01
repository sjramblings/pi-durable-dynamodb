# pi-durable-dynamodb

> Community package, not affiliated with or endorsed by Earendil Works or the pi project. Experimental (0.x): pi-durable itself is marked experimental upstream, so this package pins `@earendil-works/pi-durable` 1.7.0 exactly.

A storage backend for [`@earendil-works/pi-durable`](https://www.npmjs.com/package/@earendil-works/pi-durable) 1.7 that
keeps each session in Amazon DynamoDB, with batch bodies over 350 KB in Amazon S3. A session written by one process can
be resumed by another, on another machine, and only one process writes a session at a time: when a second process
opens it, the first one's next commit throws `WriterFenced`, which fails its Harness instead of letting two writers
interleave.

It passes pi-durable's own storage conformance suite against a real table, and is tested for takeover of a busy
writer, a process killed mid-turn, lost responses, large values and retention (see [Testing](#testing)).

pi-durable marks its storage API experimental; this package is pinned to the version it is tested with.

## Install

```sh
npm install @sjramblings/pi-durable-dynamodb @earendil-works/pi-durable@1.7.0 @earendil-works/chord@1.7.0 @earendil-works/pi-ai@1.7.0 \
  @aws-sdk/client-dynamodb @aws-sdk/client-s3
```

`@earendil-works/pi-durable` is a peer dependency (exactly 1.7.0). `@earendil-works/chord` (for `BACKGROUND_CONTEXT`)
and `@earendil-works/pi-ai` (models) are what the quick start imports besides it. Node 22.19 or later (pi-durable's
own floor; running the `.ts` example directly needs Node's type stripping, on by default from 22.18), or Bun.

## Quick start

Create the table and bucket (see [Table and bucket](#table-and-bucket)), then open a Harness on the storage. This
example answers one turn, closes, reopens the session and reads the answer back. It uses pi-ai's scripted faux model so
it runs without model access; use your own provider in its place.

```ts
// One chat turn on a pi-durable Harness stored in DynamoDB, then a reopen that restores it.
// Run: TABLE_NAME=... BUCKET_NAME=... SESSION_ID=... AWS_REGION=... node examples/minimal.ts
// The model is pi-ai's scripted faux provider, so this runs without model access; use your own provider in its place.
import { DynamoDBClient } from "@aws-sdk/client-dynamodb";
import { S3Client } from "@aws-sdk/client-s3";
import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import { fauxAssistantMessage, fauxProvider } from "@earendil-works/pi-ai";
import { createModels } from "@earendil-works/pi-ai/models";
import { createRegistry, Harness } from "@earendil-works/pi-durable";
import { openDynamoDBStorage } from "@sjramblings/pi-durable-dynamodb";

const context = BACKGROUND_CONTEXT;
const table = process.env.TABLE_NAME;
const bucket = process.env.BUCKET_NAME;
const sessionId = process.env.SESSION_ID;
if (!table || !bucket || !sessionId) throw new Error("set TABLE_NAME, BUCKET_NAME and SESSION_ID");

// Bounded timeouts, so a stalled request fails and is retried instead of hanging a commit.
const requestHandler = { connectionTimeout: 3_000, requestTimeout: 10_000 };
const client = new DynamoDBClient({ requestHandler });
const s3 = new S3Client({ requestHandler });

const faux = fauxProvider();
const models = createModels();
models.setProvider(faux.provider);
const model = faux.getModel();

// Expire the session's items and large bodies 30 days after it starts (DynamoDB TTL and the bucket's lifecycle rule).
// A session keeps one ttl: fix it when the session starts, keep it with your session record, pass it on every open.
const ttl = Math.floor(Date.now() / 1000) + 30 * 24 * 3600;

async function openHarness(): Promise<Harness> {
	const storage = await openDynamoDBStorage({ client, s3, table: table as string, bucket: bucket as string, sessionId: sessionId as string, ttl });
	return Harness.open(storage, { models, registry: createRegistry() }, context);
}

// First process: one turn.
const harness = await openHarness();
const root = await harness.root(context, { agent: { model: { provider: model.provider, modelId: model.id } } });
faux.appendResponses([fauxAssistantMessage("Stored in DynamoDB.")]);
const submission = await root.submit({ type: "input", content: "Where are you stored?" }, context);
await submission.wait(context);
const lastAnswer = async (conversation: typeof root): Promise<string> => {
	const page = await conversation.entries({ order: "descending" }, 10, undefined, context);
	const answer = page.items.find((entry) => entry.kind === "pi.assistant");
	return JSON.stringify((answer as { model?: unknown } | undefined)?.model ?? null);
};
console.log(`answer: ${await lastAnswer(root)}`);
await harness.close(context);

// A later process (or another microVM): reopen and read the same conversation back.
const again = await openHarness();
const restored = await again.root(context);
console.log(`restored: ${await lastAnswer(restored)}`);
await again.close(context);
```

```sh
TABLE_NAME=my-sessions BUCKET_NAME=my-sessions-bodies SESSION_ID=demo-1 AWS_REGION=ap-southeast-2 node examples/minimal.ts
```

`openDynamoDBStorage()` claims the session (unless `readOnly`), reads every stored batch and replays it into
pi-durable's in-memory reference storage, which then serves every read. Each commit is written to DynamoDB before its
receipt is given.

## How it works

Each session is one partition (`pk` = session id). Every pi-durable commit (a batch) is one item at the next sequence
number (`sk` = `c#` plus the seq, padded to 15 digits), written with `attribute_not_exists`, so a seq is stored at most
once. A commit of several batches is one `TransactWriteItems` (split every 100 batches or ~3.5 MB), so each batch is
stored whole or not at all.

**The fence.** Writers write consecutive seqs and stop at their first failure. To open a session, a writer reads the
newest seq `L` and places claim markers on seqs `L+1 .. L+8` in parallel, each a conditional put. Once it holds one
marker, every seq below that marker is taken, so an older writer's next commit lands on an occupied seq and throws
`WriterFenced`. A writer that commits back to back can take only the seqs it commits during one round trip, so the
window wins in one round; if an old writer ever filled the whole window, the next window doubles (to 256). A process
killed while placing its window can leave a gap; each marker records its window, so a later writer fills such a gap
before replaying, and a gap anywhere else is refused as `LogCorrupt` (for example items deleted by TTL). After its
claim the writer reads the log; if it finds another writer's marker (or a gap in another writer's window) above its own
highest marker, someone claimed after it, and its open throws `WriterFenced` instead of writing past the newer claim.
So the latest opener wins, and of two opens that overlap at most one succeeds.

**Large values.** A batch body is gzip-compressed JSON (compression runs off the event loop). A body still over
350 KB is written to S3 first, under `<prefix><url-encoded session id>/<seq>-<attempt>.json.gz`, and its item holds
the key, size and SHA-256, which every read checks. An item never points at a missing object.

**Retries.** Every write is retried on throttling, conflicts, server errors and network failures until
`commitTimeoutMs`, with the same idempotency identity: a single put carries an attempt id, so a retry that finds its
own item knows the first attempt was applied; a transaction is resent with the same `ClientRequestToken`. Only when
the outcome is still unknown at the deadline does `commit()` throw `AppendOutcomeUnknown`; the storage then refuses
every call until reopened, and a reopen shows exactly what was stored.

**Identity.** Each open gets a writer identity from `crypto.getRandomValues()`, plus your `writerId` if you pass one.
Nothing in the package uses `crypto.randomUUID()` or `Math.random()` (see [Known limits](#known-limits)).

## Table and bucket

| Attribute | Type | On | Meaning |
|---|---|---|---|
| `pk` | S (partition key) | every item | session id |
| `sk` | S (sort key) | every item | `c#` + seq, 15 digits |
| `seq` | N | every item | the sequence number |
| `kind` | S | every item | `batch` or `claim` |
| `ttl` | N | every item, when the `ttl` option is set | expiry, epoch seconds (DynamoDB TTL attribute) |
| `epoch`, `enc`, `n`, `a` | N, S, N, S | batch | writer's claim seq, encoding (`json+gzip`), write count, attempt id |
| `body` | B | batch, inline | gzip JSON of the batch's writes |
| `s3Key`, `sha256`, `bytes` | S, S, N | batch, spilled | where the body is in S3, its digest and size |
| `owner`, `w0`, `w1`, `claimedAt` | S, N, N, N | claim | writer identity, the window it was placed in, time |

No index is needed. On-demand capacity suits the bursty write pattern. This CloudFormation template creates both
(`examples/cloudformation.yaml`):

```yaml
AWSTemplateFormatVersion: "2010-09-09"
Description: >-
  Storage for pi-durable-dynamodb: one DynamoDB table (one partition per session) and one S3 bucket for batch bodies
  over 350 KB. Items expire through DynamoDB TTL on the `ttl` attribute; spilled bodies expire through a lifecycle rule
  on their prefix.

Parameters:
  TableName:
    Type: String
    Description: Name of the DynamoDB table.
  BucketName:
    Type: String
    Description: Globally unique name of the S3 bucket for large batch bodies.
  SpillPrefix:
    Type: String
    Default: batches/
    Description: Key prefix the storage writes large bodies under (the `prefix` option, default "batches/").
  RetentionDays:
    Type: Number
    Default: 180
    MinValue: 1
    Description: >-
      Days after which a spilled body is deleted. Set it to at least the retention your `ttl` option gives a session,
      so a body never expires before the items that point at it.

Resources:
  Table:
    Type: AWS::DynamoDB::Table
    Properties:
      TableName: !Ref TableName
      BillingMode: PAY_PER_REQUEST
      AttributeDefinitions:
        - AttributeName: pk
          AttributeType: S
        - AttributeName: sk
          AttributeType: S
      KeySchema:
        - AttributeName: pk
          KeyType: HASH
        - AttributeName: sk
          KeyType: RANGE
      TimeToLiveSpecification:
        AttributeName: ttl
        Enabled: true
      SSESpecification:
        SSEEnabled: true

  Bucket:
    Type: AWS::S3::Bucket
    Properties:
      BucketName: !Ref BucketName
      PublicAccessBlockConfiguration:
        BlockPublicAcls: true
        BlockPublicPolicy: true
        IgnorePublicAcls: true
        RestrictPublicBuckets: true
      OwnershipControls:
        Rules:
          - ObjectOwnership: BucketOwnerEnforced
      BucketEncryption:
        ServerSideEncryptionConfiguration:
          - ServerSideEncryptionByDefault:
              SSEAlgorithm: AES256
      LifecycleConfiguration:
        Rules:
          - Id: expire-spilled-bodies
            Status: Enabled
            Prefix: !Ref SpillPrefix
            ExpirationInDays: !Ref RetentionDays
            AbortIncompleteMultipartUpload:
              DaysAfterInitiation: 1

Outputs:
  TableName:
    Value: !Ref Table
  BucketName:
    Value: !Ref Bucket
```

```sh
aws cloudformation deploy --stack-name my-sessions --template-file examples/cloudformation.yaml \
  --parameter-overrides TableName=my-sessions BucketName=my-sessions-bodies RetentionDays=180
```

## IAM permissions

The least the storage needs: reads and conditional puts on the table (transactions are authorised by their put
actions), and object reads, writes and deletes under the spill prefix. `s3:ListBucket` is needed only for
`sweepSpill()`. Replace `<region>`, `<account-id>`, `<table>` and `<bucket>`; if you change `prefix`, change
`batches/` too. Add `kms:Decrypt` and `kms:GenerateDataKey` if your table or bucket uses a customer-managed key.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "SessionLog",
      "Effect": "Allow",
      "Action": ["dynamodb:Query", "dynamodb:GetItem", "dynamodb:PutItem"],
      "Resource": "arn:aws:dynamodb:<region>:<account-id>:table/<table>"
    },
    {
      "Sid": "LargeBodies",
      "Effect": "Allow",
      "Action": ["s3:PutObject", "s3:GetObject", "s3:DeleteObject"],
      "Resource": "arn:aws:s3:::<bucket>/batches/*"
    },
    {
      "Sid": "SweepListing",
      "Effect": "Allow",
      "Action": "s3:ListBucket",
      "Resource": "arn:aws:s3:::<bucket>",
      "Condition": { "StringLike": { "s3:prefix": "batches/*" } }
    }
  ]
}
```

## Options

`openDynamoDBStorage(options)` returns a `DynamoDBStorage` (a pi-durable `Storage`, plus `sessionId`, `epoch` and
`openStats`).

| Option | Default | |
|---|---|---|
| `client`, `s3` | required | AWS SDK v3 clients. Give them bounded timeouts, e.g. `requestHandler: { connectionTimeout: 3_000, requestTimeout: 10_000 }`. |
| `table`, `bucket`, `sessionId` | required | |
| `prefix` | `"batches/"` | S3 key prefix for large bodies; match the bucket's lifecycle rule and IAM policy. |
| `ttl` | none | Epoch seconds written on every item and spilled object. A session keeps one ttl: a writer whose `ttl` differs from the session's (or is missing when the session has one) is refused with a `RangeError` before it writes anything. |
| `readOnly` | `false` | A viewer: no claim, no writes. |
| `writerId` | none | Your name for this writer, kept in its claim markers. A random suffix is always added. |
| `commitTimeoutMs` | 15,000 | The deadline of one commit, from its start (large-body uploads included). Retries stop at it, and no request goes out after it: a commit that missed it with nothing possibly stored throws `AppendFailed`, otherwise `AppendOutcomeUnknown`. |
| `claimTimeoutMs` | 20,000 | How long open tries to claim and read before `ClaimFailed`. |

Errors, all of which fail the pi-durable Session that sees them (reopen to continue):

| Error | When |
|---|---|
| `WriterFenced` | a newer writer opened the session; this writer must stop (from `commit()`, or from open when a newer claim landed while it was opening) |
| `AppendOutcomeUnknown` | a commit may have been stored (an attempt went out and its answer was lost), and retrying did not settle it; a reopen shows whether it was stored |
| `AppendFailed` | a commit was definitely not stored (refused by AWS before any attempt could have applied, a programming error, or its deadline passed before it was sent) |
| `ClaimFailed` | open could not claim the session in time |
| `SessionExpired` | the session's `ttl` has passed |
| `LogCorrupt` | stored data does not read back as written (missing seq, missing or altered body) |
| `StoragePoisoned` | any call after a failed commit |
| `StorageReadOnly` | `commit()` on a read-only storage |
| `UnsupportedClient` | a writer's DynamoDB client has no AWS SDK v3 `httpSigningMiddleware` step, which the commit-deadline check is attached after (thrown by open, before anything is written; a client that loses the step later fails its next commit with `AppendFailed`) |

## Retention

Set `ttl` (epoch seconds) to the session's start plus your retention, keep it with your session record, and pass the
same value on every open (a different one is refused). DynamoDB TTL then deletes the items, and the bucket's lifecycle
rule deletes spilled bodies `RetentionDays` after they were written; set `RetentionDays` to at least your retention so a
body never goes before its item. DynamoDB deletes expired items late (often days) and one by one, so the storage does
not rely on it: once the earliest `ttl` on a session's items has passed, `openDynamoDBStorage()` throws
`SessionExpired`, whatever items remain, and a writer's open checks this before it writes any claim marker.

A commit deletes the S3 bodies of batches it knows were not stored, and never a body once any attempt of its commit may
have been applied. A body can be left behind when a commit's outcome stayed unknown or the process died between
writing the body and its item. `sweepSpill({ client, s3, table, bucket, sessionId })` deletes a session's bodies that no
item refers to and that are older than `olderThanMs` (default one hour). That bound must be at least `commitTimeoutMs`
plus `requestWindowMs` (defaults 15 s and 15 min; pass your writers' values), or `sweepSpill()` throws a `RangeError`:
a writer never sends the item for a body after its commit deadline (checked after the request is signed), and AWS
refuses a signed request after that window, so an older unreferenced body can never become referenced, even by a
process paused mid-commit. The lifecycle rule removes leftovers in any case.

`sweepSpill()` cannot see the writers' settings: it checks `olderThanMs` against the `commitTimeoutMs` you declare to
it. Declare the largest `commitTimeoutMs` any writer of the session uses (the default 15 s if none sets it); declaring
a smaller one than a writer actually uses lets the sweep delete a body that writer can still reference.

## Cost

Per 1,000 chat turns, ap-southeast-2 on-demand prices (DynamoDB USD 0.71 per million write units and USD 0.285 per
GB-month; S3 USD 0.0055 per 1,000 PUTs and USD 0.025 per GB-month), storage kept 180 days, free tiers ignored. A turn
is a prompt, a ~10 s streamed answer and one tool call returning ~20 KB: about 6 immediate commits plus the streamed
progress commits.

| Progress setting | Write units per turn | Writes | Storage, 180 days | Total per 1,000 turns |
|---|---|---|---|---|
| pi-durable default (progress stored at most every 1 s) | ~24 | USD 0.017 | USD 0.031 | **USD 0.048** |
| `persistWithinMs: 100` | ~75 | USD 0.053 | USD 0.077 | **USD 0.130** |

A single-batch commit is one `PutItem` (1 write unit per KB of compressed body). A group commit is a transaction, billed
at twice the units. Opening a session as a writer adds 8 small claim markers (8 write units, about USD 0.000006).
Opening reads the whole log once (strongly consistent, 1 read unit per 4 KB). Bodies over 350 KB cost one S3 PUT each.

## Performance

Measured on 2026-12-01 in ap-southeast-2 with on-demand tables, pi-durable 1.7.0 and a scripted model (no model
latency), so the figures are storage time only. The AgentCore row comes from the prototype this package grew out of,
which writes one conditional `PutItem` per commit exactly as this package does; this package's own claim has not yet
been measured inside AgentCore. The laptop rows were measured on this package from a laptop in Sydney over the
internet, and include that network path. Treat all of them as indicative, not as a benchmark.

| Where | Commit p50 / p99 | Resume a 200-turn session | 1 MB + 5 MB batch: commit / reopen |
|---|---|---|---|
| Inside an AgentCore Runtime microVM, same region | 4.3 / 10.0 ms | 57 ms | 512 / 126 ms |
| A laptop to the region | 31 / 49 ms | 223 ms | 1,673 / 393 ms |

Taking over a session whose old writer commits back to back: 30 of 30 takeovers succeeded in each of two runs (single
batches and group commits), claim p50 ~100 ms and at most 430 ms from a laptop, and every old writer's next commit threw
`WriterFenced`.

Long sessions, each opened in a fresh process from a laptop to the region (answers of ~250 words; memory is the growth
from just before the open to just after, with garbage collected):

| Session | Batches | Open (claim, read, replay) | Harness ready | Heap | Resident memory |
|---|---|---|---|---|---|
| 200 turns | 801 | 392 ms | 403 ms | 24 MB | 40 MB |
| 2,000 turns | 8,001 | 1,457 ms | 1,463 ms | 78 MB | 151 MB |

Open time and memory grow about linearly with the session. Inside the region the read is several times faster (the
200-turn resume above took 57 ms in AgentCore against about 220 ms from a laptop).

## Known limits

- **The whole session is held in memory**, as in pi-durable's JSONL backend, large values included. Open reads the
  whole log. Both grow linearly with the session (see [Performance](#performance)); very long sessions want
  compaction at the pi-durable level or a fresh session.
- **One writer per session, newest opener wins.** A fenced writer keeps serving reads from memory until its next
  commit throws. pi-durable commits a tool call's intent before the tool runs, so a fenced writer never starts a new
  tool; a tool already running when another process takes over still finishes, and a tool declared `replay: "safe"`
  can run again in the new process. Make side-effecting tools idempotent. Two opens of one session at the same moment
  can both fail with `WriterFenced` (never both succeed); retry the open.
- **Snapshot-restored runtimes.** MicroVMs restored from one snapshot (as AgentCore Runtime does) have been seen to
  return the same `crypto.randomUUID()` and `Math.random()` values in every clone, while `crypto.getRandomValues()`
  differed. This package draws identities only from `crypto.getRandomValues()`; also pass a `writerId` that names the
  runtime session, and check your own code for ids drawn from `randomUUID()`.
- **Experimental upstream.** The storage replays through `MemoryStorage.prepareCommit()` of pi-durable 1.7.0 and its
  stored write format; a new pi-durable version needs a new release of this package.
- **Deferred progress.** pi-durable stores streamed progress at most every `persistWithinMs` (1 s by default), so a
  crash loses up to that much of a streaming answer, by pi-durable's design. A killed turn is kept as an interrupted
  assistant entry, and resuming runs the turn again.
- **One partition per session**: one session's writes cannot exceed one DynamoDB partition's throughput (far above
  a chat's needs).
- **Never write or delete a session's items by other means.** The fence relies on every writer going through this
  storage; a removed item is reported as `LogCorrupt`.

## Testing

The tests live in the source repository, not in the npm package. From a clone:

```sh
bun test test/unit          # fast, no AWS: conformance and behaviour over in-process doubles
PI_DURABLE_DDB_TABLE=... PI_DURABLE_DDB_BUCKET=... AWS_REGION=... bun test test/aws   # against your own table
```

## License

MIT
