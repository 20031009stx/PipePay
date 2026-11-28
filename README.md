# PipePay core implementation

The Go implementation covers signed payment exchange, incremental pre-settlement, and leader handover. The outgoing leader finishes settling its round and passes the updated balances to its successor while participants collect payments for the next round. [Core Go source](experiments/offchain/Concurrency/concurrency.go)
