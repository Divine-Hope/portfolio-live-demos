# 0011. Take the live demos offline, keep the code and the archive

Date: 2026-12-07
Status: Accepted

## Context

The demos ran in AWS from 5 October 2026. November cost $8.94 with tax (Cost Explorer): the public IPv4 address $3.60, the EBS disk $3.08, S3 $0.29, Cost Explorer API calls $0.30, tax $1.67. The t4g.small was free until 31 December 2026, so compute would have pushed that past the $10 budget in January.

Almost nobody used it. PostHog, 11 October to 4 December 2026: 46 views of the live demos page from 23 visitors, 7 of them in November and none in December. No one ran a query or copied the embed snippet.

## Decision

Destroy everything in `infra/live` except the two S3 buckets and the budget. The archive keeps every hour of Parquet the demos wrote. The snapshot bucket keeps the last `live.json`. The deploy workflow and CI's plan job go too: there's no host to deploy to, and no GitHub role left to plan with.

The portfolio site drops the live demos page and the teaser on its home page.

## Consequences

The code, tests and docs stay, and `make up-offline` still runs the whole stack on a laptop. The resume proof, the benchmarks and the end-to-end tests don't need AWS.

The API URL in older links and screenshots no longer answers.

The full stack's code is kept in `infra/retired/` and tagged `live-demos-final`. Bringing it back means copying it into place, setting the GitHub secrets again, and applying ([how](../../infra/retired/README.md)). A new host restores itself from the archive ([ADR 0010](0010-spot-host-in-an-auto-scaling-group.md)), so the history isn't lost.
