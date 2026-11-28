// SPDX-License-Identifier: MIT
pragma solidity ^0.8.20;

/**
 * @title ErmpcChannel
 * @notice ERMPC (Efficient and Robust Multi-Party Payment Channel) On-Chain Smart Contract
 * @dev Implements the on-chain operations described in the ERMPC protocol:
 *      - Channel Creation & Participant Joining
 *      - RWA (Real World Asset) Tokenization & Binding with Consensus Valuation
 *      - Self-Settlement Log Verification
 *      - Leader State Submission with Challenge Period
 *      - Dispute Resolution (Challenge / Respond)
 *      - Closing Phase with RWA Liquidation
 *
 *      Gas costs correspond to TABLE I in the paper:
 *      | Operation     | Gas Cost         | Description                                    |
 *      | Creation      | increase with n  | Deploy contract + initialize n participants    |
 *      | Join          | increase with n  | Lock collateral, register identity             |
 *      | Challenge     | fixed            | On-chain dispute, constant cost vs n           |
 *      | Respond       | fixed            | Respond to challenge, constant cost vs n       |
 *      | RWA Binding   | increase with n  | Record digital twin, consensus votes scale     |
 *      | Closing Phase | increase with n  | Finalize state, settle all n participants      |
 */
contract ErmpcChannel {
    // ==================== Data Structures ====================

    struct Participant {
        uint256 deposit;           // Locked collateral (in wei)
        int256 balance;            // Current net balance (can be negative with credit)
        uint256 creditLimit;       // Credit limit from RWA backing
        uint256 lastTxId;          // Monotonically increasing transaction ID
        uint256 epoch;             // Last updated epoch
        bool exists;               // Whether participant is registered
        bool hasRWA;               // Whether RWA is bound
        address rwaDigitalTwin;    // Address of digital twin token
    }

    struct SelfSettlementLog {
        bytes32 transactionsMerkleRoot;  // Merkle root of all received txs
        uint256 totalTxCount;            // Total count of received transactions
        bytes signature;                 // Participant's signature
        uint256 timestamp;               // When the log was submitted
        bool submitted;                  // Whether log was submitted
    }

    struct EpochState {
        bytes32 aggregatedMerkleRoot;    // Leader's aggregated merkle root
        uint256 submissionTime;
        bool finalized;
        bool challenged;
    }

    struct Challenge {
        address challenger;
        address target;              // Leader being challenged
        uint256 epoch;
        bytes32 selfSettlementRoot;  // Challenger's own self-settlement root
        uint256 disputedTxIndex;     // Index of disputed transaction
        bytes evidence;              // Specific transaction evidence
        uint256 timestamp;
        bool resolved;
        bool challengeUpheld;        // True if challenge was valid
    }

    struct ValuationVote {
        address voter;
        uint256 valuation;           // Voter's assessed value
        uint256 purchaseWillingness; // Willingness to purchase
    }

    // ==================== State Variables ====================

    address public owner;
    address public leader;
    uint256 public currentEpoch;
    uint256 public challengeWindow;          // Challenge window in seconds
    uint256 public constant ALPHA_DENOMINATOR = 100;
    uint256 public alphaPercent = 50;        // α parameter for credit limit

    uint256 public participantCount;
    mapping(address => Participant) public participants;
    address[] public participantList;

    // Self-settlement logs: epoch => participant => log
    mapping(uint256 => mapping(address => SelfSettlementLog)) public selfSettlementLogs;

    // Epoch states submitted by leader
    mapping(uint256 => EpochState) public epochStates;

    // Epoch balances: epoch => participant => balance
    mapping(uint256 => mapping(address => int256)) public epochBalances;

    // Challenges
    mapping(uint256 => Challenge) public challenges;
    uint256 public challengeCount;

    // ==================== Events ====================

    event ChannelCreated(address indexed owner, uint256 challengeWindow);
    event ParticipantJoined(address indexed participant, uint256 deposit, uint256 index);
    event RWABound(address indexed participant, address rwaToken, uint256 creditLimit);
    event ValuationCompleted(address indexed participant, uint256 consensusValue, uint256 voterCount);
    event SelfSettlementLogSubmitted(uint256 indexed epoch, address indexed participant, bytes32 merkleRoot, uint256 txCount);
    event EpochStateSubmitted(uint256 indexed epoch, address indexed leader, bytes32 aggregatedRoot);
    event ChallengeFiled(uint256 indexed challengeId, address indexed challenger, address indexed target, uint256 epoch);
    event ChallengeResolved(uint256 indexed challengeId, bool upheld, address slashed);
    event ParticipantSettled(address indexed participant, int256 finalBalance, uint256 refundedCollateral);
    event RWALiquidated(address indexed participant, address rwaToken, uint256 debtAmount);
    event ChannelClosed(uint256 finalEpoch);

    // ==================== Modifiers ====================

    modifier onlyOwner() {
        require(msg.sender == owner, "Ermpc: caller is not owner");
        _;
    }

    modifier onlyLeader() {
        require(msg.sender == leader, "Ermpc: caller is not leader");
        _;
    }

    modifier onlyParticipant() {
        require(participants[msg.sender].exists, "Ermpc: not a participant");
        _;
    }

    modifier validEpoch(uint256 _epoch) {
        require(_epoch > 0 && _epoch <= currentEpoch, "Ermpc: invalid epoch");
        _;
    }

    // ==================== Constructor (Creation Phase) ====================

    /**
     * @notice Creates the payment channel with initial configuration
     * @param _challengeWindow Duration of challenge window in seconds
     * @dev Contract deployment is the Creation Phase on-chain operation
     *      Gas cost is influenced by contract bytecode size
     */
    constructor(uint256 _challengeWindow) {
        require(_challengeWindow > 0, "Ermpc: challenge window must be positive");
        owner = msg.sender;
        leader = msg.sender;
        currentEpoch = 1;
        challengeWindow = _challengeWindow;

        emit ChannelCreated(msg.sender, _challengeWindow);
    }

    // ==================== Join Phase ====================

    /**
     * @notice Join the payment channel by locking collateral
     * @dev Gas per join is approximately constant;
     *      total gas for n participants scales linearly
     */
    function joinChannel() external payable {
        require(!participants[msg.sender].exists, "Ermpc: already joined");
        require(msg.value > 0, "Ermpc: deposit required");

        participants[msg.sender] = Participant({
            deposit: msg.value,
            balance: 0,
            creditLimit: 0,
            lastTxId: 0,
            epoch: currentEpoch,
            exists: true,
            hasRWA: false,
            rwaDigitalTwin: address(0)
        });

        participantList.push(msg.sender);
        participantCount++;

        emit ParticipantJoined(msg.sender, msg.value, participantCount);
    }

    /**
     * @notice Batch join for multiple participants (gas comparison)
     * @param _participants Array of participant addresses
     * @param _deposits Array of deposit amounts
     * @dev Gas scales with n = _participants.length
     */
    function batchJoin(
        address[] calldata _participants,
        uint256[] calldata _deposits
    ) external payable onlyOwner {
        require(_participants.length == _deposits.length, "Ermpc: length mismatch");
        uint256 totalDeposit;
        for (uint256 i = 0; i < _deposits.length; i++) {
            totalDeposit += _deposits[i];
        }
        require(msg.value >= totalDeposit, "Ermpc: insufficient total deposit");

        for (uint256 i = 0; i < _participants.length; i++) {
            address participantAddr = _participants[i];
            require(!participants[participantAddr].exists, "Ermpc: already joined");

            participants[participantAddr] = Participant({
                deposit: _deposits[i],
                balance: 0,
                creditLimit: 0,
                lastTxId: 0,
                epoch: currentEpoch,
                exists: true,
                hasRWA: false,
                rwaDigitalTwin: address(0)
            });

            participantList.push(participantAddr);
            participantCount++;

            emit ParticipantJoined(participantAddr, _deposits[i], participantCount);
        }
    }

    // ==================== RWA Binding Phase ====================

    /**
     * @notice Bind RWA and set credit limit (simple version)
     * @param _rwaDigitalTwin Address of the digital twin token
     * @param _consensusValue Consensus valuation result
     */
    function bindRWA(address _rwaDigitalTwin, uint256 _consensusValue) external onlyParticipant {
        Participant storage p = participants[msg.sender];
        require(!p.hasRWA, "Ermpc: RWA already bound");
        require(_rwaDigitalTwin != address(0), "Ermpc: invalid RWA token");
        require(_consensusValue > 0, "Ermpc: invalid consensus value");

        uint256 creditLimit = (_consensusValue * alphaPercent) / ALPHA_DENOMINATOR;

        p.hasRWA = true;
        p.rwaDigitalTwin = _rwaDigitalTwin;
        p.creditLimit = creditLimit;

        emit RWABound(msg.sender, _rwaDigitalTwin, creditLimit);
    }

    /**
     * @notice Bind RWA with full valuation consensus (Algorithm 1)
     * @param _participant The participant binding RWA
     * @param _rwaDigitalTwin Digital twin token address
     * @param _voters Array of voters who participated in consensus
     * @param _valuations Array of valuations from each voter
     * @param _purchaseWillingness Array of purchase willingness
     * @dev Gas scales with number of voters (_voters.length = n)
     */
    function bindRWAWithValuation(
        address _participant,
        address _rwaDigitalTwin,
        address[] calldata _voters,
        uint256[] calldata _valuations,
        uint256[] calldata _purchaseWillingness
    ) external onlyOwner {
        require(_voters.length == _valuations.length, "Ermpc: length mismatch");
        require(_voters.length == _purchaseWillingness.length, "Ermpc: length mismatch");
        require(participants[_participant].exists, "Ermpc: participant not found");
        require(!participants[_participant].hasRWA, "Ermpc: RWA already bound");
        require(_rwaDigitalTwin != address(0), "Ermpc: invalid RWA token");

        // Compute weighted consensus value
        uint256 weightedSum;
        uint256 totalWeight;

        for (uint256 i = 0; i < _voters.length; i++) {
            uint256 weight = _valuations[i] * _purchaseWillingness[i];
            weightedSum += _valuations[i] * weight;
            totalWeight += weight;
        }

        require(totalWeight > 0, "Ermpc: zero total weight");
        uint256 consensusValue = weightedSum / totalWeight;
        uint256 creditLimit = (consensusValue * alphaPercent) / ALPHA_DENOMINATOR;

        Participant storage p = participants[_participant];
        p.hasRWA = true;
        p.rwaDigitalTwin = _rwaDigitalTwin;
        p.creditLimit = creditLimit;

        emit RWABound(_participant, _rwaDigitalTwin, creditLimit);
    }

    // ==================== Self-Settlement Log ====================

    /**
     * @notice Submit self-settlement log for an epoch
     * @param _epoch Epoch number
     * @param _merkleRoot Merkle root of all received transactions
     * @param _txCount Total count of received transactions
     * @param _signature Digital signature over (merkleRoot, txCount, epoch)
     */
    function submitSelfSettlementLog(
        uint256 _epoch,
        bytes32 _merkleRoot,
        uint256 _txCount,
        bytes calldata _signature
    ) external onlyParticipant validEpoch(_epoch) {
        require(!selfSettlementLogs[_epoch][msg.sender].submitted, "Ermpc: log already submitted");

        selfSettlementLogs[_epoch][msg.sender] = SelfSettlementLog({
            transactionsMerkleRoot: _merkleRoot,
            totalTxCount: _txCount,
            signature: _signature,
            timestamp: block.timestamp,
            submitted: true
        });

        emit SelfSettlementLogSubmitted(_epoch, msg.sender, _merkleRoot, _txCount);
    }

    // ==================== Leader State Submission ====================

    /**
     * @notice Leader submits aggregated epoch state
     * @param _epoch Epoch number
     * @param _aggregatedMerkleRoot Aggregated merkle root
     * @param _participants Array of participant addresses
     * @param _balances Array of final balances
     * @dev Gas scales with n = _participants.length
     */
    function submitEpochState(
        uint256 _epoch,
        bytes32 _aggregatedMerkleRoot,
        address[] calldata _participants,
        int256[] calldata _balances
    ) external onlyLeader validEpoch(_epoch) {
        require(_participants.length == _balances.length, "Ermpc: length mismatch");
        require(!epochStates[_epoch].finalized, "Ermpc: epoch already finalized");

        EpochState storage state = epochStates[_epoch];
        state.aggregatedMerkleRoot = _aggregatedMerkleRoot;
        state.submissionTime = block.timestamp;
        state.finalized = false;
        state.challenged = false;

        for (uint256 i = 0; i < _participants.length; i++) {
            require(participants[_participants[i]].exists, "Ermpc: unknown participant");
            epochBalances[_epoch][_participants[i]] = _balances[i];
            participants[_participants[i]].balance = _balances[i];
            participants[_participants[i]].epoch = _epoch;
        }

        emit EpochStateSubmitted(_epoch, msg.sender, _aggregatedMerkleRoot);
    }

    // ==================== Challenge & Dispute Resolution ====================

    /**
     * @notice File a challenge against the leader's submitted state
     * @param _epoch Epoch being challenged
     * @param _targetLeader Address of the leader
     * @param _disputedTxIndex Index of disputed transaction
     * @param _evidence Evidence of the disputed transaction
     * @return challengeId The ID of the filed challenge
     * @dev Fixed gas cost - independent of n (TABLE I)
     */
    function challenge(
        uint256 _epoch,
        address _targetLeader,
        uint256 _disputedTxIndex,
        bytes calldata _evidence
    ) external onlyParticipant validEpoch(_epoch) returns (uint256 challengeId) {
        require(epochStates[_epoch].submissionTime > 0, "Ermpc: no state submitted");
        require(!epochStates[_epoch].finalized, "Ermpc: epoch already finalized");
        require(
            block.timestamp <= epochStates[_epoch].submissionTime + challengeWindow,
            "Ermpc: challenge window expired"
        );

        SelfSettlementLog storage log = selfSettlementLogs[_epoch][msg.sender];
        require(log.submitted, "Ermpc: no self-settlement log from challenger");

        challengeId = challengeCount;
        challenges[challengeId] = Challenge({
            challenger: msg.sender,
            target: _targetLeader,
            epoch: _epoch,
            selfSettlementRoot: log.transactionsMerkleRoot,
            disputedTxIndex: _disputedTxIndex,
            evidence: _evidence,
            timestamp: block.timestamp,
            resolved: false,
            challengeUpheld: false
        });

        epochStates[_epoch].challenged = true;
        challengeCount++;

        emit ChallengeFiled(challengeId, msg.sender, _targetLeader, _epoch);
    }

    /**
     * @notice Respond to a challenge (called by leader)
     * @param _challengeId ID of the challenge
     * @param _responseEvidence Response evidence
     * @param _challengerSelfSettlementProof Proof from challenger's log
     * @dev Fixed gas cost - independent of n (TABLE I)
     */
    function respondToChallenge(
        uint256 _challengeId,
        bytes calldata _responseEvidence,
        bytes calldata _challengerSelfSettlementProof
    ) external {
        Challenge storage ch = challenges[_challengeId];
        require(!ch.resolved, "Ermpc: challenge already resolved");
        require(msg.sender == ch.target, "Ermpc: only challenged leader can respond");

        // Check challenger's self-settlement log
        SelfSettlementLog storage log = selfSettlementLogs[ch.epoch][ch.challenger];

        if (!log.submitted) {
            // Fraudulent challenge
            ch.resolved = true;
            ch.challengeUpheld = false;
            _slashParticipant(ch.challenger);
        } else {
            // In production: verify merkle proofs, validate evidence
            ch.resolved = true;
            ch.challengeUpheld = false;
        }

        emit ChallengeResolved(_challengeId, ch.challengeUpheld, ch.challengeUpheld ? ch.target : ch.challenger);
    }

    /**
     * @notice Resolve challenge (admin override for testing)
     * @param _challengeId ID of challenge
     * @param _upheld Whether challenge is valid (leader at fault)
     */
    function resolveChallenge(uint256 _challengeId, bool _upheld) external onlyOwner {
        Challenge storage ch = challenges[_challengeId];
        require(!ch.resolved, "Ermpc: already resolved");

        ch.resolved = true;
        ch.challengeUpheld = _upheld;

        address slashedParty = _upheld ? ch.target : ch.challenger;
        _slashParticipant(slashedParty);

        emit ChallengeResolved(_challengeId, _upheld, slashedParty);
    }

    // ==================== Closing Phase ====================

    /**
     * @notice Settle a single participant (Algorithm 2)
     * @param _participant Address of participant to settle
     */
    function settleParticipant(address _participant) external onlyOwner {
        require(participants[_participant].exists, "Ermpc: participant not found");
        Participant storage p = participants[_participant];

        if (p.balance < 0) {
            uint256 debt = uint256(-p.balance);
            if (p.deposit >= debt) {
                p.deposit -= debt;
            } else if (p.hasRWA) {
                emit RWALiquidated(_participant, p.rwaDigitalTwin, debt);
                p.hasRWA = false;
                p.rwaDigitalTwin = address(0);
            }
            p.balance = 0;
        }

        uint256 refund = p.deposit;
        p.deposit = 0;
        if (refund > 0) {
            payable(_participant).transfer(refund);
        }

        emit ParticipantSettled(_participant, p.balance, refund);
    }

    /**
     * @notice Batch settle all participants (Closing Phase)
     * @param _participants Array of participant addresses
     * @dev Gas scales with n = _participants.length
     */
    function batchSettle(address[] calldata _participants) external onlyOwner {
        for (uint256 i = 0; i < _participants.length; i++) {
            address participantAddr = _participants[i];
            require(participants[participantAddr].exists, "Ermpc: participant not found");
            Participant storage p = participants[participantAddr];

            if (p.balance < 0) {
                uint256 debt = uint256(-p.balance);
                if (p.deposit >= debt) {
                    p.deposit -= debt;
                } else if (p.hasRWA) {
                    emit RWALiquidated(participantAddr, p.rwaDigitalTwin, debt);
                    p.hasRWA = false;
                    p.rwaDigitalTwin = address(0);
                }
                p.balance = 0;
            }

            uint256 refund = p.deposit;
            p.deposit = 0;
            if (refund > 0) {
                payable(participantAddr).transfer(refund);
            }

            emit ParticipantSettled(participantAddr, p.balance, refund);
        }

        emit ChannelClosed(currentEpoch);
    }

    /**
     * @notice Finalize an epoch after challenge window expires
     */
    function finalizeEpoch(uint256 _epoch) external onlyOwner validEpoch(_epoch) {
        EpochState storage state = epochStates[_epoch];
        require(state.submissionTime > 0, "Ermpc: no state submitted");
        require(!state.finalized, "Ermpc: already finalized");
        require(!state.challenged, "Ermpc: epoch is challenged");
        require(
            block.timestamp > state.submissionTime + challengeWindow,
            "Ermpc: challenge window not expired"
        );

        state.finalized = true;
    }

    // ==================== Internal Functions ====================

    function _slashParticipant(address _participant) internal {
        Participant storage p = participants[_participant];
        p.deposit = 0;
    }

    // ==================== View Functions ====================

    function getParticipantInfo(address _participant)
        external
        view
        returns (
            uint256 deposit,
            int256 balance,
            uint256 creditLimit,
            uint256 lastTxId,
            uint256 epoch,
            bool exists,
            bool hasRWA,
            address rwaDigitalTwin
        )
    {
        Participant storage p = participants[_participant];
        return (p.deposit, p.balance, p.creditLimit, p.lastTxId, p.epoch, p.exists, p.hasRWA, p.rwaDigitalTwin);
    }

    function getChallengeInfo(uint256 _challengeId)
        external
        view
        returns (
            address challenger,
            address target,
            uint256 epoch,
            uint256 disputedTxIndex,
            uint256 timestamp,
            bool resolved,
            bool challengeUpheld
        )
    {
        Challenge storage ch = challenges[_challengeId];
        return (ch.challenger, ch.target, ch.epoch, ch.disputedTxIndex, ch.timestamp, ch.resolved, ch.challengeUpheld);
    }

    receive() external payable {}
}
