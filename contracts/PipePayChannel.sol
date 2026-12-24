// SPDX-License-Identifier: MIT
pragma solidity ^0.8.20;

/// @dev The agreed issuer represents a whole asset by SHARES ERC-1155
/// units of a unique token ID. Asset authenticity is external to the channel.
interface IPipePayAsset {
    function balanceOf(address holder, uint256 id) external view returns (uint256);
    function safeTransferFrom(address from, address to, uint256 id, uint256 amount, bytes calldata data) external;
}

/// @title PipePay fixed-membership channel
/// @notice Research implementation. One instance covers one configuration.
/// @dev Requires P256VERIFY (EIP-7951). Members, records and votes use the
/// zero-based ordering and SHA-256 encodings in protocols/pipepay_wire.go.
/// New purchase commitments are made at the opening boundary, before payments.
/// Build with Solidity 0.8.20, the optimizer and via IR enabled.
contract PipePayChannel {
    enum Phase { Funding, Open, Challenge, Liquidating, Closed, Cancelled }

    struct Member {
        bytes32 x;
        bytes32 y;
        uint128 deposit;
        uint128 credit;
        int128 balance;
        uint128 pendingIncome;
        uint64 blockedEpoch;
    }

    struct Checkpoint {
        uint64 epoch;
        bytes32 predecessor;
        bytes32 declarations;
        bytes32 decisions;
        int128[] balances;
    }

    struct Payment {
        uint64 epoch;
        uint32 payer;
        uint64 id;
        uint32 payee;
        uint128 amount;
    }

    struct Record {
        Payment payment;
        bytes payerSig;
        bytes payeeSig;
    }

    struct Batch {
        uint64 epoch;
        uint32 member;
        uint32 index;
        uint32 count;
        bytes32 root;
    }

    struct Declaration {
        uint64 epoch;
        uint32 member;
        uint32 outCount;
        uint32 inCount;
        uint128 outAmount;
        uint128 inAmount;
        bytes32 root;
    }

    struct Evidence {
        bytes32 digest;
        uint32 payee;
        uint128 amount;
    }

    bytes32 public immutable channel;
    uint32 public immutable size;
    uint64 private immutable epochLength;
    uint64 private immutable challengeWindow;
    uint64 public immutable fundingDeadline;
    uint16 private immutable alphaBps;
    IPipePayAsset private immutable issuer;
    Phase public phase;
    mapping(address => uint32) private slot;
    mapping(uint32 => Member) public members;
    mapping(bytes32 => bool) private enrolled;
    uint128 private deposits;
    uint32 private joined;
    bytes32 public configuration;
    bytes32 public checkpoint;
    uint64 public bestEpoch;
    uint64 public openedAt;
    uint64 public lastEpoch;
    uint256 public deadline;

    // One heap entry per key, ordered by (epoch, payer, local ID).
    uint256[] private heap;
    mapping(uint256 => Evidence) private evidence;
    uint256 public replayCursor;

    event Joined(uint32 indexed member, address indexed account, uint128 deposit);
    event Opened(bytes32 indexed configuration, bytes32 genesis);
    event CheckpointAccepted(uint64 indexed epoch, bytes32 indexed state);
    event Closing(uint64 lastEpoch, uint256 deadline);
    event Registered(uint256 indexed key, bytes32 tupleDigest);
    event Replayed(uint256 indexed key, bool accepted);
    event Equivocation(uint32 indexed leader, uint64 indexed epoch, bytes32 first, bytes32 second);
    event BalancesFinalized(uint64 checkpointEpoch, uint256 processed);

    error InvalidState();
    error InvalidMember();
    error InvalidEvidence();
    error InvalidSignature();
    error InvalidBalance();
    error InvalidBid();
    error TransferFailed();

    constructor(
        address[] memory roster, uint64 fundingEnd, uint64 period, uint64 window,
        uint16 creditBps, IPipePayAsset assetIssuer
    ) {
        if (roster.length < 2 || roster.length > 512 || fundingEnd <= block.timestamp ||
            period == 0 || window == 0 || creditBps > 10_000) revert InvalidState();
        channel = sha256(abi.encode(block.chainid, address(this)));
        size = uint32(roster.length);
        for (uint32 i; i < size; ++i) {
            address account = roster[i];
            if (account == address(0) || slot[account] != 0) revert InvalidMember();
            slot[account] = i + 1;
        }
        fundingDeadline = fundingEnd;
        epochLength = period;
        challengeWindow = window;
        alphaBps = creditBps;
        issuer = assetIssuer;
    }

    function terms() external view returns (uint64 period, uint64 window, uint16 creditBps, IPipePayAsset assetIssuer) {
        return (epochLength, challengeWindow, alphaBps, issuer);
    }

    function indexOf(address account) public view returns (uint32) {
        uint32 s = slot[account];
        if (s == 0) revert InvalidMember();
        return s - 1;
    }

    modifier memberOnly() {
        if (slot[msg.sender] == 0) revert InvalidMember();
        _;
    }

    modifier funding() {
        if (busy || phase != Phase.Funding || block.timestamp >= fundingDeadline) revert InvalidState();
        _;
    }

    modifier registering() {
        if (phase != Phase.Challenge || block.timestamp > deadline) revert InvalidState();
        _;
    }

    // Missing precompiles can return success with empty data. Require the
    // exact 32-byte success value, including for the enrollment proof.
    function _verify(uint32 i, bytes32 digest, bytes calldata signature) private view {
        if (i >= size || signature.length != 64) revert InvalidSignature();
        Member storage m = members[i];
        (bool ok, bytes memory result) = address(0x100).staticcall(
            abi.encodePacked(digest, signature, m.x, m.y)
        );
        if (!ok || result.length != 32 || abi.decode(result, (uint256)) != 1) revert InvalidSignature();
    }

    /// The roster sets the join order used for rotation and bid tie-breaking.
    function join(bytes32 x, bytes32 y, bytes calldata proof) external payable funding {
        uint32 i = indexOf(msg.sender);
        Member storage m = members[i];
        bytes32 key = sha256(abi.encodePacked(x, y));
        if (i != joined || msg.value == 0 || msg.value > type(uint96).max || enrolled[key]) {
            revert InvalidMember();
        }
        m.x = x;
        m.y = y;
        m.deposit = uint128(msg.value);
        m.balance = int128(m.deposit);
        _verify(i, sha256(abi.encodePacked(uint8(10), channel, i, msg.sender, m.deposit, x, y)), proof);
        enrolled[key] = true;
        ++joined;
        deposits += m.deposit;
        emit Joined(i, msg.sender, m.deposit);
    }

    function genesis() public view returns (bytes32 config, bytes32 state) {
        if (round.confirmBy != 0) revert InvalidState();
        config = sha256(abi.encodePacked(uint8(9), channel, size));
        int128[] memory initial = new int128[](size);
        for (uint32 i; i < size; ++i) {
            Member storage m = members[i];
            if (m.deposit == 0) revert InvalidMember();
            config = sha256(abi.encodePacked(config, i, m.x, m.y, m.deposit, m.credit));
            initial[i] = int128(m.deposit);
        }
        // Each allocation binds the asset, borrower, buyer, share, price and
        // reserved cost. Keep the original wire encoding for an empty book.
        if (commitments != bytes32(0)) config = sha256(abi.encodePacked(config, commitments));
        state = sha256(abi.encodePacked(
            uint8(6), channel, uint64(0), bytes32(0), config, bytes32(0), bytes32(0),
            sha256(abi.encodePacked(initial))
        ));
    }

    function _unanimous(bytes32 digest, bytes[] calldata signatures) private view {
        if (signatures.length != size) revert InvalidSignature();
        for (uint32 i; i < size; ++i) _verify(i, digest, signatures[i]);
    }

    /// All members approve the same roster, deposits, credit limits and purchases.
    function open(bytes[] calldata approvals) external funding memberOnly {
        (configuration, checkpoint) = genesis();
        _unanimous(sha256(abi.encodePacked(uint8(11), checkpoint)), approvals);
        phase = Phase.Open;
        openedAt = uint64(block.timestamp);
        emit Opened(configuration, checkpoint);
    }

    function cancelUnopened() external {
        if (phase != Phase.Funding || block.timestamp < fundingDeadline) revert InvalidState();
        phase = Phase.Cancelled;
    }

    function epoch() public view returns (uint64) {
        if (phase != Phase.Open) return lastEpoch;
        return 1 + uint64((block.timestamp - openedAt) / epochLength);
    }

    function requestClose() external memberOnly {
        if (phase != Phase.Open) revert InvalidState();
        lastEpoch = epoch();
        deadline = block.timestamp + challengeWindow;
        phase = Phase.Challenge;
        emit Closing(lastEpoch, deadline);
    }

    function stateDigest(Checkpoint calldata cp) public view returns (bytes32) {
        return sha256(abi.encodePacked(
            uint8(6), channel, cp.epoch, cp.predecessor, configuration,
            cp.declarations, cp.decisions, sha256(abi.encodePacked(cp.balances))
        ));
    }

    /// A certificate can skip intervening epochs. Only an increasing, fully
    /// validated checkpoint changes the replay base. Votes sign tag 8, never 7.
    function submitCheckpoint(Checkpoint calldata cp, bytes[] calldata votes) external memberOnly {
        if (phase != Phase.Open && (phase != Phase.Challenge || block.timestamp > deadline)) {
            revert InvalidState();
        }
        if (cp.epoch <= bestEpoch || cp.epoch > epoch() || cp.balances.length != size ||
            (cp.epoch == bestEpoch + 1 && cp.predecessor != checkpoint)) revert InvalidEvidence();
        bytes32 state = stateDigest(cp);
        _unanimous(sha256(abi.encodePacked(uint8(8), state)), votes);
        int256 total;
        for (uint32 i; i < size; ++i) {
            int128 b = cp.balances[i];
            Member storage m = members[i];
            if (int256(b) - int128(escrow[i]) < -int128(m.credit)) revert InvalidBalance();
            total += b;
            m.balance = b;
        }
        if (total != int256(uint256(deposits))) revert InvalidBalance();
        bestEpoch = cp.epoch;
        checkpoint = state;
        emit CheckpointAccepted(bestEpoch, state);
    }

    function paymentDigest(Payment calldata p) private view returns (bytes32) {
        return sha256(abi.encodePacked(uint8(1), channel, p.epoch, p.payer, p.id, p.payee, p.amount));
    }

    function _check(Record calldata r) private view returns (bytes32 digest) {
        Payment calldata p = r.payment;
        if (p.epoch <= bestEpoch || p.epoch > lastEpoch || p.payer == p.payee ||
            p.payer >= size || p.payee >= size || p.id == 0 || p.amount == 0) revert InvalidEvidence();
        digest = paymentDigest(p);
        _verify(p.payer, digest, r.payerSig);
        _verify(p.payee, digest, r.payeeSig);
    }

    function registerPayment(Record calldata r) external registering {
        uint32 i = indexOf(msg.sender);
        if (i != r.payment.payer && i != r.payment.payee) revert InvalidMember();
        _register(r.payment, _check(r));
    }

    function registerBatchEntry(
        Record calldata r, Batch calldata b, bytes calldata signature, uint32 position, bytes32[] calldata proof
    ) external registering {
        if (b.epoch != r.payment.epoch || b.index == 0) revert InvalidEvidence();
        _verify(b.member, sha256(abi.encodePacked(
            uint8(2), channel, b.epoch, b.member, b.index, b.count, b.root
        )), signature);
        _entry(r, b.member, b.root, b.count, position, proof);
    }

    function declarationDigest(Declaration calldata d) private view returns (bytes32) {
        return sha256(abi.encodePacked(
            uint8(3), channel, d.epoch, d.member, d.outCount, d.inCount,
            d.outAmount, d.inAmount, d.root
        ));
    }

    function registerDeclaredEntry(
        Record calldata r, Declaration calldata d, bytes calldata signature, uint32 position, bytes32[] calldata proof
    ) external registering {
        if (d.epoch != r.payment.epoch) revert InvalidEvidence();
        _verify(d.member, declarationDigest(d), signature);
        _entry(r, d.member, d.root, uint256(d.outCount) + d.inCount, position, proof);
    }

    // Odd nodes duplicate themselves. Their proof omits the redundant sibling.
    function _entry(
        Record calldata r, uint32 signer, bytes32 root, uint256 count, uint256 pos, bytes32[] calldata proof
    ) private {
        if (pos >= count || (signer != r.payment.payer && signer != r.payment.payee)) revert InvalidEvidence();
        bytes32 digest = _check(r);
        uint8 direction = signer == r.payment.payer ? 0 : 1;
        bytes32 h = sha256(abi.encodePacked(uint8(4), direction, digest, r.payerSig, r.payeeSig));
        uint256 used;
        while (count > 1) {
            bytes32 sibling = h;
            if ((pos ^ 1) < count) {
                if (used == proof.length) revert InvalidEvidence();
                sibling = proof[used++];
            }
            h = (pos & 1) == 0 ? sha256(abi.encodePacked(h, sibling)) : sha256(abi.encodePacked(sibling, h));
            pos >>= 1;
            count = (count + 1) / 2;
        }
        if (used != proof.length || h != root) revert InvalidEvidence();
        _register(r.payment, digest);
    }

    function _register(Payment calldata p, bytes32 digest) private {
        uint256 key = (uint256(p.epoch) << 96) | (uint256(p.payer) << 64) | p.id;
        Evidence storage current = evidence[key];
        if (current.amount == 0) {
            uint256 i = heap.length;
            heap.push(key);
            while (i > 0) {
                uint256 parent = (i - 1) / 2;
                if (heap[parent] <= key) break;
                heap[i] = heap[parent];
                i = parent;
            }
            heap[i] = key;
        } else if (digest >= current.digest) {
            return;
        }
        evidence[key] = Evidence(digest, p.payee, p.amount);
        emit Registered(key, digest);
    }

    function pendingKeys() external view returns (uint256) { return heap.length; }

    function _pop() private returns (uint256 key) {
        key = heap[0];
        uint256 n = heap.length - 1;
        uint256 tail = heap[n];
        heap.pop();
        if (n == 0) return key;
        uint256 i;
        while (2 * i + 1 < n) {
            uint256 child = 2 * i + 1;
            if (child + 1 < n && heap[child + 1] < heap[child]) ++child;
            if (tail <= heap[child]) break;
            heap[i] = heap[child];
            i = child;
        }
        heap[i] = tail;
    }

    /// Processing begins strictly after the last admissible evidence block.
    /// A rejected or subsequently covered key still advances the cursor.
    function replay(uint256 steps) external memberOnly {
        if (phase != Phase.Challenge || block.timestamp <= deadline || steps == 0) revert InvalidState();
        for (uint256 i; i < steps && heap.length > 0; ++i) {
            uint256 key = _pop();
            ++replayCursor;
            uint64 j = uint64(key >> 96);
            if (j <= bestEpoch) continue;
            uint32 sender = uint32(key >> 64);
            Member storage payer = members[sender];
            Evidence storage item = evidence[key];
            int256 remaining = int256(payer.balance) + int128(payer.credit)
                - int128(escrow[sender]) - int256(uint256(payer.pendingIncome));
            bool accepted = payer.blockedEpoch != j && remaining >= int256(uint256(item.amount));
            if (accepted) {
                Member storage recipient = members[item.payee];
                payer.balance -= int128(item.amount);
                recipient.balance += int128(item.amount);
                recipient.pendingIncome += item.amount;
            } else {
                payer.blockedEpoch = j;
            }
            emit Replayed(key, accepted);
        }
    }

    function finalizeBalances() external memberOnly {
        if (phase != Phase.Challenge || block.timestamp <= deadline || heap.length != 0) revert InvalidState();
        phase = Phase.Liquidating;
        emit BalancesFinalized(bestEpoch, replayCursor);
    }

    /// Collateral-weighted round robin without materializing one slot per wei.
    /// Locate the pass containing the desired slot, then walk its active members.
    function leaderAt(uint64 j) public view returns (uint32) {
        if (j == 0 || j > epoch()) revert InvalidState();
        uint256[] memory weights = new uint256[](size);
        uint256 divisor;
        uint256 high;
        for (uint32 i; i < size; ++i) {
            uint256 d = members[i].deposit;
            weights[i] = d;
            if (d > high) high = d;
            while (d != 0) (divisor, d) = (d, divisor % d);
        }
        high /= divisor;
        for (uint32 i; i < size; ++i) weights[i] /= divisor;
        uint256 target = (j - 1) % (deposits / divisor);
        uint256 low;
        uint256 previous;
        while (high - low > 1) {
            uint256 mid = (high + low) / 2;
            uint256 count;
            for (uint32 i; i < size; ++i) count += weights[i] < mid ? weights[i] : mid;
            if (count > target) high = mid;
            else { low = mid; previous = count; }
        }
        for (uint32 i; i < size; ++i) {
            if (weights[i] > low && previous++ == target) return i;
        }
        revert InvalidState();
    }

    /// Evidence of conflicting proposals is separate from balance resolution.
    /// A privately signed payment alone does not prove delivery to a leader.
    function reportEquivocation(
        Checkpoint calldata a, bytes calldata sigA, Checkpoint calldata b, bytes calldata sigB
    ) external registering {
        if (a.epoch != b.epoch || a.predecessor != b.predecessor ||
            a.balances.length != size || b.balances.length != size) revert InvalidEvidence();
        bytes32 first = stateDigest(a);
        bytes32 second = stateDigest(b);
        if (first == second) revert InvalidEvidence();
        uint32 leader = leaderAt(a.epoch);
        _verify(leader, sha256(abi.encodePacked(uint8(7), first)), sigA);
        _verify(leader, sha256(abi.encodePacked(uint8(7), second)), sigB);
        emit Equivocation(leader, a.epoch, first, second);
    }

    event DeclarationConflict(uint32 indexed member, uint64 indexed epoch, bytes32 first, bytes32 second);

    function reportDeclarationConflict(
        Declaration calldata a, bytes calldata sigA, Declaration calldata b, bytes calldata sigB
    ) external registering {
        if (a.member != b.member || a.epoch != b.epoch || a.epoch == 0 || a.epoch > lastEpoch) {
            revert InvalidEvidence();
        }
        bytes32 first = declarationDigest(a);
        bytes32 second = declarationDigest(b);
        if (first == second) revert InvalidEvidence();
        _verify(a.member, first, sigA);
        _verify(a.member, second, sigB);
        emit DeclarationConflict(a.member, a.epoch, first, second);
    }

    // --- Algorithm 1: one pledged asset at a time, before S0 is signed. ---

    // One whole certificate consists of one million ERC-1155 units.
    uint32 private constant SHARES = 1_000_000;

    struct Bid {
        uint32 buyer;
        uint96 valuation;
        uint32 requested;
        bytes signature;
    }

    struct Quote {
        uint32 buyer;
        uint96 valuation;
        uint32 requested;
        uint32 confirmed;
        bool answered;
    }

    struct Round {
        uint64 confirmBy;
        uint32 borrower;
        uint32 count;
        uint32 pending;
        uint32 cursor;
        uint32 remaining;
        uint128 funded;
        uint128 weights;
        uint256 weighted;
    }

    struct Offer {
        uint32 buyer;
        uint224 numerator; // Whole-asset price = numerator / denominator.
        uint32 share;
        uint96 cost;
        uint128 denominator;
    }

    struct Pledge {
        uint256 token;
        uint32 unsold;
        uint32 nextBid;
        bool bound;
    }

    uint64 public roundId;
    Round public round;
    bytes32 public commitments;
    mapping(uint64 => mapping(uint32 => Quote)) public qualified;
    mapping(uint32 => uint128) private escrow;
    mapping(uint32 => Pledge) public pledges;
    mapping(uint256 => bool) private boundToken;
    mapping(uint32 => Offer[]) public offers;
    mapping(uint256 => mapping(uint32 => uint32)) public purchased;
    bool private busy;

    event ValuationPublished(uint64 indexed id, uint32 indexed borrower, uint256 indexed token,
        uint256 weighted, uint128 weights, uint32 count, uint64 confirmBy);
    event RoundCancelled(uint64 indexed id);
    event Pledged(uint32 indexed borrower, uint256 indexed token, uint128 funded, uint128 credit);
    event Purchased(uint32 indexed borrower, uint32 indexed buyer, uint32 shares, uint128 cost);

    modifier guarded() {
        if (busy) revert InvalidState();
        busy = true;
        _;
        busy = false;
    }

    /// Escrow is part of a member's balance. Unused funds are released for
    /// everyone together when the channel closes or funding is cancelled.
    function reserved(uint32 i) public view returns (uint128) {
        return phase == Phase.Cancelled || phase == Phase.Closed ? 0 : escrow[i];
    }

    // Keep V and purchase prices as exact ratios. Round only the final
    // reserve up to a whole wei and the credit cap down to a whole wei.
    function _cost(uint32 share, uint256 numerator, uint128 denominator) private pure returns (uint96) {
        uint256 scale = uint256(SHARES) * denominator;
        return uint96((share * numerator + scale - 1) / scale);
    }

    function _limit(Round memory r) private view returns (uint128) {
        if (r.weights == 0) return 0;
        return uint128(r.weighted * alphaBps / (uint256(r.weights) * 10_000));
    }

    function _verifyBid(Bid calldata b, uint32 borrower, uint256 token, uint64 confirmBy) private view {
        _verify(b.buyer, sha256(abi.encodePacked(
            uint8(12), channel, roundId, borrower, token, b.buyer, b.valuation, b.requested, confirmBy
        )), b.signature);
    }

    function _qualify(Round memory r, uint256 token, Bid[] calldata bids) private {
        if (bids.length >= size) revert InvalidBid();
        bool[] memory seen = new bool[](size);
        for (uint256 i; i < bids.length; ++i) {
            Bid calldata b = bids[i];
            if (b.buyer >= size || b.buyer == r.borrower || seen[b.buyer] || b.valuation == 0 ||
                b.requested == 0 || b.requested > SHARES) revert InvalidBid();
            if (i != 0 && (bids[i - 1].valuation < b.valuation ||
                (bids[i - 1].valuation == b.valuation && bids[i - 1].buyer >= b.buyer))) revert InvalidBid();
            seen[b.buyer] = true;

            uint96 cost = _cost(b.requested, b.valuation, 1);
            if (cost > members[b.buyer].deposit - escrow[b.buyer]) continue;
            _verifyBid(b, r.borrower, token, r.confirmBy);
            escrow[b.buyer] += cost;
            qualified[roundId][r.count++] = Quote(b.buyer, b.valuation, b.requested, 0, false);
            // Use unrounded q*v weights. At most 511 terms of 96+96+20 bits.
            uint256 weight = uint256(b.valuation) * b.requested;
            r.weights += uint128(weight);
            r.weighted += weight * b.valuation;
        }
    }

    /// Supply bids in descending valuation order, then ascending member index.
    /// Signed bids use the next round ID and the agreed confirmation deadline.
    /// The issuer's token ID identifies the certificate locked for this borrower.
    function bindRWA(uint256 token, uint64 confirmBy, Bid[] calldata bids) external funding guarded {
        uint32 borrower = indexOf(msg.sender);
        if (joined != size || round.confirmBy != 0 || pledges[borrower].bound || boundToken[token] ||
            address(issuer) == address(0) || confirmBy <= block.timestamp || confirmBy >= fundingDeadline) {
            revert InvalidState();
        }
        ++roundId;
        pledges[borrower] = Pledge(token, SHARES, 0, true);
        boundToken[token] = true;
        issuer.safeTransferFrom(msg.sender, address(this), token, SHARES, "");
        if (issuer.balanceOf(address(this), token) != SHARES) revert TransferFailed();

        Round memory r;
        r.borrower = borrower;
        r.confirmBy = confirmBy;
        r.remaining = SHARES;
        _qualify(r, token, bids);
        emit ValuationPublished(roundId, borrower, token, r.weighted, r.weights, r.count, confirmBy);
        // A nonempty book always has a fully funded, binding highest bid.
        // If the valuation cap is zero, release only this round's reservations.
        if (_limit(r) == 0) {
            for (uint32 i; i < r.count; ++i) {
                Quote storage q = qualified[roundId][i];
                escrow[q.buyer] -= _cost(q.requested, q.valuation, 1);
            }
            delete pledges[borrower];
            delete boundToken[token];
            issuer.safeTransferFrom(address(this), msg.sender, token, SHARES, "");
            emit RoundCancelled(roundId);
            return;
        }
        while (r.pending < r.count) {
            Quote storage q = qualified[roundId][r.count - r.pending - 1];
            if (uint256(q.valuation) * r.weights >= r.weighted) break;
            ++r.pending;
        }
        round = r;
    }

    /// Only below-valuation bidders choose a new cap. Zero withdraws the bid.
    /// Until allocation no other round or payment can consume the top-up funds.
    function confirmBid(uint64 id, uint32 index, uint32 confirmed) external funding {
        Round storage r = round;
        if (id != roundId || block.timestamp >= r.confirmBy || index >= r.count) revert InvalidState();
        Quote storage q = qualified[id][index];
        if (q.buyer != indexOf(msg.sender) || uint256(q.valuation) * r.weights >= r.weighted ||
            q.answered || confirmed > q.requested) revert InvalidBid();
        q.confirmed = confirmed;
        q.answered = true;
        --r.pending;
    }

    function _allocate(Round memory r, Quote storage q) private {
        // Drop the provisional amount and replace it atomically by the cost
        // of the allocated share. Expired lower bids have a zero confirmation.
        uint32 buyer = q.buyer;
        escrow[buyer] -= _cost(q.requested, q.valuation, 1);
        bool binding = uint256(q.valuation) * r.weights >= r.weighted;
        uint32 share = binding ? q.requested : q.confirmed;
        if (share > r.remaining) share = r.remaining;
        if (share == 0) return;
        uint256 numerator = binding ? q.valuation : r.weighted;
        uint128 denominator = binding ? 1 : r.weights;
        uint96 cost = _cost(share, numerator, denominator);
        if (cost > members[buyer].deposit - escrow[buyer]) return;
        escrow[buyer] += cost;
        r.remaining -= share;
        r.funded += cost;
        // Even the weighted numerator is below 2^221 for the bounded roster.
        offers[r.borrower].push(Offer(buyer, uint224(numerator), share, cost, denominator));
        commitments = sha256(abi.encodePacked(
            commitments, r.borrower, pledges[r.borrower].token, buyer, share, numerator, denominator, cost
        ));
    }

    /// Process the sorted book in bounded calls. An unfunded increase leaves
    /// the share available to the next bidder at the same published valuation.
    function finalizeRWA(uint64 id, uint256 steps) external funding {
        Round memory r = round;
        if (id != roundId || r.confirmBy == 0 || steps == 0 ||
            (r.pending != 0 && block.timestamp < r.confirmBy)) revert InvalidState();
        for (uint256 k; k < steps && r.cursor < r.count; ++k) {
            _allocate(r, qualified[id][r.cursor++]);
        }
        if (r.cursor < r.count) {
            round = r;
            return;
        }
        uint128 limit = _limit(r);
        uint128 credit = limit < r.funded ? limit : r.funded;
        members[r.borrower].credit = credit;
        emit Pledged(r.borrower, pledges[r.borrower].token, r.funded, credit);
        delete round;
    }

    function supportsInterface(bytes4 id) external pure returns (bool) {
        return id == 0x01ffc9a7 || id == 0x4e2312e0;
    }

    function onERC1155Received(address operator, address from, uint256 id, uint256 amount, bytes calldata)
        external view returns (bytes4)
    {
        if (msg.sender != address(issuer) || !busy || operator != address(this) || phase != Phase.Funding ||
            !boundToken[id] || amount != SHARES || pledges[indexOf(from)].token != id) revert TransferFailed();
        return this.onERC1155Received.selector;
    }

    function onERC1155BatchReceived(address, address, uint256[] calldata, uint256[] calldata, bytes calldata)
        external pure returns (bytes4)
    {
        revert TransferFailed();
    }

    // --- Algorithm 2: settle only from funded allocations. ---

    uint32 public nextBorrower;
    uint128 private repayments;
    uint128 public totalClaims;
    mapping(uint32 => int128) private adjustment;
    mapping(uint32 => uint128) public withdrawn;

    event DebtPaid(uint32 indexed borrower, uint256 amount);
    event Closed(uint128 totalClaims);
    event Withdrawn(uint32 indexed member, uint128 amount);

    /// A separate repayment cannot increase the budget for replay.
    function repay() external payable registering {
        uint32 i = indexOf(msg.sender);
        if (msg.value == 0 || uint128(adjustment[i]) + msg.value > members[i].credit) revert InvalidBalance();
        adjustment[i] += int128(uint128(msg.value));
        repayments += uint128(msg.value);
        emit DebtPaid(i, msg.value);
    }

    /// Final payment balances stay fixed. Net includes separate repayments
    /// and purchases, and still contains any unexercised purchase reserves.
    function net(uint32 i) public view returns (int128) {
        return members[i].balance + adjustment[i];
    }

    function _purchase(uint32 borrower, Pledge storage asset, Offer storage offer, uint128 debt) private {
        uint128 cost = offer.cost;
        uint32 share = offer.share;
        if (debt < cost) {
            // Round up to the smallest transferable ERC-1155 unit, but
            // charge exactly the remaining debt on the last purchase.
            cost = debt;
            uint256 units = uint256(debt) * SHARES * offer.denominator;
            share = uint32((units + offer.numerator - 1) / offer.numerator);
        }
        escrow[offer.buyer] -= cost;
        adjustment[offer.buyer] -= int128(cost);
        adjustment[borrower] += int128(cost);
        purchased[asset.token][offer.buyer] += share;
        asset.unsold -= share;
        emit Purchased(borrower, offer.buyer, share, cost);
    }

    /// Each purchase debits the buyer's net and escrow equally, leaving its
    /// unreserved balance z unchanged. Only sales of its own asset increase z.
    function liquidate(uint256 steps) external memberOnly {
        if (phase != Phase.Liquidating || steps == 0) revert InvalidState();
        for (uint256 k; k < steps && nextBorrower < size; ++k) {
            uint32 i = nextBorrower;
            int128 z = net(i) - int128(escrow[i]);
            if (z < 0) {
                // Debt is bounded by credit, which is bounded by funded offers.
                Pledge storage asset = pledges[i];
                _purchase(i, asset, offers[i][asset.nextBid++], uint128(-z));
            } else {
                ++nextBorrower;
            }
        }
        if (nextBorrower == size) {
            // All z are nonnegative. Unlock every residual reserve together.
            totalClaims = deposits + repayments;
            phase = Phase.Closed;
            emit Closed(totalClaims);
        }
    }

    function withdrawable(uint32 i) public view returns (uint128) {
        uint128 due;
        if (phase == Phase.Cancelled) due = members[i].deposit;
        if (phase == Phase.Closed) due = uint128(net(i));
        return due - withdrawn[i];
    }

    function withdraw(address payable destination) external guarded {
        uint32 i = indexOf(msg.sender);
        uint128 due = withdrawable(i);
        if (destination == address(0) || due == 0) revert InvalidBalance();
        withdrawn[i] += due;
        (bool ok,) = destination.call{value: due}("");
        if (!ok) revert TransferFailed();
        emit Withdrawn(i, due);
    }

    function claimShares(uint32 borrower, address destination) external guarded {
        if ((phase != Phase.Cancelled && phase != Phase.Closed) || destination == address(0)) {
            revert InvalidState();
        }
        uint32 i = indexOf(msg.sender);
        Pledge storage asset = pledges[borrower];
        if (!asset.bound) revert InvalidState();
        uint32 shares;
        if (i == borrower) {
            shares = asset.unsold;
            asset.unsold = 0;
        } else {
            shares = purchased[asset.token][i];
            purchased[asset.token][i] = 0;
        }
        if (shares == 0) revert InvalidBalance();
        issuer.safeTransferFrom(address(this), destination, asset.token, shares, "");
    }
}
