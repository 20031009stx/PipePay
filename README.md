# PipePay

PipePay overlaps payment execution with settlement of the preceding epoch.

- [PipePay](experiments/protocols/pipepay.go)
- [Garou](experiments/protocols/garou.go)
- [ScutumPay](experiments/protocols/scutum.go)
- [HyperPay](experiments/protocols/hyperpay.go)

The [Solidity channel](contracts/PipePayChannel.sol) is a research prototype for EVMs with [P256VERIFY](https://eips.ethereum.org/EIPS/eip-7951). It uses a fixed roster, a timed dispute window and bounded replay. The optional RWA mechanism assumes an agreed ERC-1155 issuer.
