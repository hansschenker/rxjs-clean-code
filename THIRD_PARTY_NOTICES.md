# Third-party notices

The educational implementations of map, filter, tap, mapTo, pluck, pairwise, distinct, distinctUntilChanged, distinctUntilKeyChanged, take, takeWhile and takeUntil, and the linked-subscriber adapter are based on the behavior and source of the [ReactiveX/RxJS 7.8.2 release](https://github.com/ReactiveX/rxjs/tree/7.8.2), licensed under the Apache License, Version 2.0.

The local implementations are modified versions organized by reactive responsibility, with named notification handlers, explicit type contracts and equivalent behavior tested against that release. The project depends on the original RxJS package and uses its subscription machinery. RxJS and its original source are attributable to the RxJS project and contributors.

The original license text is retained in [licenses/RxJS-LICENSE.txt](licenses/RxJS-LICENSE.txt). See the exact reference files in [CC-02 operator batch 1](docs/CC-02-operator-batch-01.md), [batch 2](docs/CC-02-operator-batch-02.md), [batch 3](docs/CC-02-operator-batch-03.md) and [batch 4](docs/CC-02-operator-batch-04.md).
