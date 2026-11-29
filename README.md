# PipePay

PipePay pipelines off-chain payments and settlement in a multi-party payment channel. While the outgoing leader settles its epoch, participants exchange and sign payments for the next epoch. The incoming leader installs the updated balances and then processes settlement batches for its epoch. [Core Go implementation](experiments/offchain/Concurrency/concurrency.go)

## Network model and message sizes

The manuscript’s throughput experiments ran in a single-process Go simulator. Participants exchange typed values over Go channels. For a message of modeled size `B` bytes, the simulator adds a uniformly sampled propagation delay of 80–119 ms and a serialization delay of `floor(B / 2.5)` microseconds. The nominal rate of 20 Mbit/s determines the serialization term for each message, and the delays of concurrent messages overlap.

The reported peak of approximately 35,000 TPS is the aggregate completion rate in this simulator. A single shared 20 Mbit/s link carrying all of those completions in one direction would have a budget of approximately 71.4 bytes per completion. The simulator applies its rate parameter to individual messages and records modeled payload lengths and completion counts. Physical-link utilization is an interface-level measurement outside this in-process setup.

The delay calculation uses the length of the JSON encoding. A populated signature is 65 bytes before encoding and occupies 130 hexadecimal characters. The PipePay transaction metadata and timing fields are unexported and therefore omitted from the byte count, while the typed Go values still carry them.

| PipePay message | Modeled payload |
| --- | ---: |
| Sender to receiver, with the sender's signature | 178 B |
| Receiver to sender, with both signatures | 308 B |
| Nonempty settlement batch of `k` countersigned transactions | `309k + 1` B |

The bilateral exchange contributes 486 modeled bytes across both directions. Each receiver signs its settlement batch once and sends that signature separately from the transaction slice used for the delay calculation. The slice keeps both signatures on each transaction. The simulator uses uncompressed JSON. State handover and broadcasts carry additional, state-dependent payloads.

## Baseline implementations and workload

The evaluation in the manuscript reports an Intel Xeon Gold 5220R CPU at 2.20 GHz. The off-chain comparison uses local Go implementations of Garou, ScutumPay, and HyperPay under the same message delay model. The table summarizes their payment paths and representative payload lengths. The examples use unit payments, one-digit IDs and epoch numbers, and a 19-digit Unix nanosecond timestamp for ScutumPay. Actual modeled lengths vary with message contents.

| Comparison implementation | Payment-path messages | State update |
| --- | --- | --- |
| Garou | Transaction-ID request and reply, 2 B each. Signed request, 360 B. Countersigned reply and forward to the leader, 490 B each. The ID messages encode as `{}` because their fields are unexported. | The leader applies the collected payments at the epoch boundary and gathers state signatures. |
| ScutumPay | Payer request, 271 B. Primary-to-backup synchronization, 581 B. Backup acknowledgment, 172 B. Feedback to each payment participant, 320 B. | Two supervisors rotate each epoch. The primary counts a payment after receiving the backup acknowledgment and applying the balance update within the trading window. Epoch timing includes the subsequent state update. |
| HyperPay | Transaction-ID request, 83 B. Leader-signed ID reply, 213 B. Signed transfer to the receiver, 343 B. | The leader proposes a checkpoint to a validator committee. The simulator counts the transaction set during next-state calculation, before collecting checkpoint replies. |

The offered rates are 10,000, 20,000, and 40,000 transactions per second across all senders. A case with a trading window of `e` seconds allocates `offered rate × e` unit transfers. The uniform, Gaussian, and Poisson settings distribute this fixed total among the senders, whose transfers are then paced across the window.

- The participant sweep uses 20, 50, 100, 200, and 300 participants with a 30-second trading window.
- The epoch-duration sweep uses 200 participants with trading windows of 2, 5, 10, 30, and 60 seconds.

The simulator divides each implementation's epoch completion count by its elapsed epoch time and averages those per-epoch TPS values. PipePay records the count when the leader completes the epoch's state update.
