### Adaptive Batching Design

HoloStream sends records between workers in batches that are flushed when they
reach a fixed size (32KB) or when a fixed timer (200ms) fires. This project adds
a metric-driven controller that adjusts batching at runtime based on downstream
capacity, backpressure, and worker utilization.

## Repository layout
| Path | Contents |
|---|---|
| `DESIGN.md` | Design document for the adaptive batching controller |
| `holostream/` | HoloStream source code (see `holostream/README.md` for how to deploy) |
| `holostream/batchExperiments/` | Test pipelines and producers for the batching experiments |

## Status
- **Midterm:** studied static batching, added metrics, ran baseline experiments on CloudLab

## Midterm Experiments

Refer to [link](https://github.com/CS-551/Fall26-Team-8/blob/main/holostream/README.md) for specific run instructions

## Midterm Experiments:

1. Varying batch size and timeout
   
2. Introducing artificial delays to workers
   
3. Workload Spikes

Our midterm results can be found [here](https://github.com/CS-551/Fall26-Team-8/tree/main/MidtermResults)
