# RxJS Clean Code — Milestone roadmap

Reference version: RxJS 7.8.2.

The milestones form a learning and construction sequence. Later milestones can be refined as earlier discoveries inform the project.

| Milestone | Subject | Deliverable | Status |
| --- | --- | --- | --- |
| CC-01 | [Clean Code Foundations](docs/CC-01-clean-code-foundations.md) | Manifesto, principles, reference workflow and verification | Complete |
| CC-02 | Semantic Naming | Naming rules for values, sources, operators and workflows. [Operator implementation batch 1](docs/CC-02-operator-batch-01.md), [batch 2](docs/CC-02-operator-batch-02.md) and [batch 3](docs/CC-02-operator-batch-03.md) complete; [batch 4](docs/CC-02-operator-batch-04.md) in progress | In progress |
| CC-03 | Type Flow | Strongly typed boundaries, operator contracts, inference and type tests | Planned |
| CC-04 | Functional Foundations | Pure functions, first-class functions, currying and partial application | Planned |
| CC-05 | Function Composition | Typed composition, identity and the mechanics of `pipe` | Planned |
| CC-06 | Reactive State Machines | State transitions, function streams and `scan` | Planned |
| CC-07 | Reactive Composition | Semantic families, strategies, parameters and composable workflows | Planned |
| CC-08 | Time and Concurrency | Schedulers, temporal policies and higher-order flattening strategies | Planned |
| CC-09 | Sharing and Distribution | Independent execution, shared execution and replay | Planned |
| CC-10 | Reactive Lifetime | Activation, ownership, dependency, cancellation and termination | Planned |
| CC-11 | Semantic Source Organization | Structure files and directories by responsibility | Planned |
| CC-12 | Verification | Type checking, marble tests, property-based tests and lifecycle checks | Planned |
| CC-13 | Canonical Examples | Practical, verified patterns for reactive applications | Planned |
| CC-14 | RxJS Source Code | Selected 7.8.2 internals assessed against Clean Code principles | Planned |
| CC-15 | Clean Code Guidelines | Consolidated, practical reference and examples | Planned |

## Milestone pattern

Each milestone should explain the intention, reveal the underlying abstraction, specify its RxJS meaning, provide a meaningful typed example and verify applicable behavior. Keep the example domain small enough that reactive responsibilities remain visible.

This follows our teaching sequence: Intuition → Specification → Verification.
