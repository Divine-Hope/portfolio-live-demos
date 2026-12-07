# Retired: the full live stack

The live demos went offline on 7 December 2026 ([ADR 0011](../../docs/adr/0011-retire-the-live-deployment.md)). This folder is the Terraform, CI and deploy workflow exactly as they ran, so the stack can come back. The same code is tagged `live-demos-final`.

| Path | Was |
|---|---|
| `live/` | `infra/live`: host, network, CloudFront, SSM, alarms, GitHub roles, buckets, budget |
| `modules/` | `infra/modules` |
| `workflows/ci.yml`, `workflows/deploy.yml` | `.github/workflows/` |
| `ci/` | `deploy/ci/`: the plan summary and digest scripts |

Nothing runs from here. Don't `terraform init` this folder with `backend.hcl`: it points at the live state, and an apply from here would rebuild everything.

## Bring it back

```sh
cp infra/retired/live/* infra/live/
cp -r infra/retired/modules/github-oidc-role infra/modules/
cp infra/retired/workflows/*.yml .github/workflows/
cp infra/retired/ci/*.sh deploy/ci/
make tf-plan    # read it: it should only add
make tf-apply
```

Then set the GitHub secrets again from `terraform output` (the plan, apply and deploy role ARNs), and the Grafana Cloud token in SSM by hand. A new host restores its data from the archive bucket on its own.
