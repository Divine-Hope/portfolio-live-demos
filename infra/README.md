# Infrastructure

Everything in AWS is Terraform, apart from the one-time account setup below. Two stacks:

| Stack | What it creates | State |
|---|---|---|
| `bootstrap/` | The S3 bucket that holds Terraform state for `live/` | Local file, gitignored |
| `live/` | Everything else (below) | In the S3 bucket |

Region `eu-west-1`. Every resource is tagged `project=livedemos` and `stack` (`bootstrap` or `live`). Terraform's version is pinned in `.terraform-version`; CI uses it too.

`live/` holds what's left since the demos went offline on 7 December 2026 ([ADR 0011](../docs/adr/0011-retire-the-live-deployment.md)). The host, network, CloudFront, SSM settings and GitHub roles are gone. Their code is kept in [`retired/`](retired/README.md), with how to bring them back.

| File | What |
|---|---|
| `budget.tf` | Monthly budget, emails at 80% actual and 100% forecast |
| `storage.tf` | The Parquet archive and the last fallback snapshot, both private |

One module, in `modules/`:

| Module | What |
|---|---|
| `private-bucket` | A private, encrypted S3 bucket that refuses plain HTTP, with optional versioning and lifecycle rules |

There's no deploy and no CI plan any more. Change `live/` from your laptop: `make tf-plan`, read it, then `make tf-apply`.

CI runs `terraform fmt`, `validate`, `tflint` (AWS ruleset) and `trivy config`. A trivy finding that's a cost choice is skipped where it fires, with the reason.

Operating it (shell, deploys, rotating secrets, resizing): [`docs/runbook.md`](../docs/runbook.md).

## What it costs

The cost table, with sources and dates, is in [docs/architecture.md](../docs/architecture.md#cost). No NAT gateway, no load balancer, no KMS keys, no DynamoDB.

## Access: SSO, no access keys

Terraform runs with short-lived credentials from IAM Identity Center (`aws sso login`). No access keys exist anywhere, so there's nothing long-lived to leak.

One-time, in the console, because this is what creates the credentials Terraform needs:

1. AWS Organizations: create an organization. The original account becomes the management account (billing and sign-in only).
2. Add a member account, `livedemos`. All the resources below live there.
3. IAM Identity Center, enabled in `eu-west-1`. One user, a permission set, and an assignment to `livedemos`.
4. On your machine: `aws configure sso`, profile name `livedemos`.

Organizations, Identity Center and member accounts cost nothing.

## Running it

```
aws sso login --sso-session <name>     # once per session
make tf-bootstrap                      # once: creates the state bucket, writes live/backend.hcl
cp infra/live/terraform.tfvars.example infra/live/terraform.tfvars   # then edit it
make tf-init
make tf-lock                           # once, then commit the .terraform.lock.hcl files
make tf-plan                           # read the plan
make tf-apply                          # applies exactly that plan
```

`make tf-validate` checks formatting and syntax without touching AWS. CI runs the same.

## State and locking

State lives in a versioned, encrypted, private bucket. Locking uses S3's own conditional writes (`use_lockfile = true`, Terraform 1.10+): a second `plan` waits until the first releases the `.tflock` object. No DynamoDB table.

## Tearing it down

```
AWS_PROFILE=livedemos terraform -chdir=infra/live destroy
```

The state bucket has `prevent_destroy` on purpose. To remove it too, delete that line, empty the bucket, then destroy `bootstrap/`.
