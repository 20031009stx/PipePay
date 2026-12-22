# PipePay

PipePay overlaps payment execution with settlement of the preceding epoch. The four Go implementations share a [discrete-event simulator](experiments/offchain/sim).

- [PipePay](experiments/offchain/protocols/pipepay.go)
- [Garou](experiments/offchain/protocols/garou.go)
- [ScutumPay](experiments/offchain/protocols/scutum.go)
- [HyperPay](experiments/offchain/protocols/hyperpay.go)

The revised PipePay simulator reserves outgoing funds, reconciles both endpoints' signed records and counts a commit after all members verify the same checkpoint. Each member can spend new income once it verifies its certificate. The [earlier receiver-only implementation](https://github.com/20031009stx/PipePay/tree/cdc28f70ec65b965eff871d4e7a55cd1afc6ef42/experiments/offchain) uses a different commitment rule.

The [Solidity channel](contracts/PipePayChannel.sol) is a research prototype for EVMs with [P256VERIFY](https://eips.ethereum.org/EIPS/eip-7951). It uses a fixed roster, a timed dispute window and bounded replay. The optional RWA mechanism assumes an agreed ERC-1155 issuer. Contract execution is outside the off-chain simulator.
