# Discovery can't keep up with acct-big

acct-big is our largest customer: 30,000 volumes in 17 regions. Discovery
has not finished a single run on it. Every run hits the 15-minute job limit,
so volumes the customer creates never show up in the inventory, and deleted
ones stay in it. The store team also tells us discovery is the heaviest
user of the store.

From `go run ./cmd/sim` (2 simulated hours, the default):

```
queue           account     runs  completed  late  ...
discovery-jobs  acct-big    16    0          16

service       store calls  docs examined  docs returned  MB returned  ...  cloud calls
discovery     440136       436383         273110         84.0              168246
```

## What we need

Over the default run (`go run ./cmd/sim`):

1. Every discovery run on acct-big completes, and the median run takes
   under a minute.
2. Discovery makes fewer than 20,000 store calls and 10,000 cloud calls, and
   reads less than 100 MB from the store.

The inventory must stay correct.

## What to hand in

A branch with your commits, and a short write-up (a PR description is
fine):

- what you changed, and why;
- how you checked it;
- what you would watch after deploying it;
- anything you noticed and did not fix.

You may use any tools you like, coding agents included.
