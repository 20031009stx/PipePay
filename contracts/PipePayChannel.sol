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
/// Deposits are the opening balances. Never refund the same deposit twice.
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

    function join(bytes32 x, bytes32 y, bytes calldata proof) external payable funding {
        uint32 i = indexOf(msg.sender);
        Member storage m = members[i];
        bytes32 key = sha256(abi.encodePacked(x, y));
        if (m.deposit != 0 || msg.value == 0 || msg.value > type(uint96).max || enrolled[key]) {
            revert InvalidMember();
        }
        m.x = x;
        m.y = y;
        m.deposit = uint128(msg.value);
        m.balance = int128(m.deposit);
        _verify(i, sha256(abi.encodePacked(uint8(10), channel, i, msg.sender, m.deposit, x, y)), proof);
        enrolled[key] = true;
        deposits += m.deposit;
        emit Joined(i, msg.sender, m.deposit);
    }

    function genesis() public view returns (bytes32 config, bytes32 state) {
        config = sha256(abi.encodePacked(uint8(9), channel, size));
        int128[] memory initial = new int128[](size);
        for (uint32 i; i < size; ++i) {
            Member storage m = members[i];
            if (m.deposit == 0) revert InvalidMember();
            config = sha256(abi.encodePacked(config, i, m.x, m.y, m.deposit, m.credit));
            initial[i] = int128(m.deposit);
        }
        state = sha256(abi.encodePacked(
            uint8(6), channel, uint64(0), bytes32(0), config, bytes32(0), bytes32(0),
            sha256(abi.encodePacked(initial))
        ));
    }

    function _unanimous(bytes32 digest, bytes[] calldata signatures) private view {
        if (signatures.length != size) revert InvalidSignature();
        for (uint32 i; i < size; ++i) _verify(i, digest, signatures[i]);
    }

    /// No account can activate an unapproved roster, deposit or credit limit.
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
            if (b < -int128(m.credit)) revert InvalidBalance();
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
            Member storage payer = members[uint32(key >> 64)];
            Evidence storage item = evidence[key];
            int256 remaining = int256(payer.balance) + int128(payer.credit) - int256(uint256(payer.pendingIncome));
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

    // --- Optional collateral for credit. No separate purchase reserve. ---

    // One unit represents one millionth of the locked asset.
    uint32 private constant SHARES = 1_000_000;

    struct Bid {
        uint32 buyer;
        uint96 valuation;
        uint32 requested;
        uint32 confirmed;
        bytes signature;
    }

    struct Offer {
        uint32 buyer;
        uint32 share;
        uint96 price;
    }

    struct Pledge {
        uint256 token;
        uint32 unsold;
        uint32 nextBid;
        bool bound;
    }

    mapping(uint32 => Pledge) public pledges;
    mapping(uint256 => bool) private boundToken;
    mapping(uint32 => Offer[]) public offers;
    mapping(uint256 => mapping(uint32 => uint32)) public purchased;
    bool private busy;

    event Pledged(uint32 indexed borrower, uint256 indexed token, uint96 valuation, uint128 credit);
    event Purchased(uint32 indexed borrower, uint32 indexed buyer, uint32 shares, uint128 cost);

    modifier guarded() {
        if (busy) revert InvalidState();
        busy = true;
        _;
        busy = false;
    }

    /// Bids arrive in descending valuation order, with member index breaking
    /// ties. Only enrolled bidders with sufficient locked deposits qualify.
    function _valuation(uint32 borrower, Bid[] calldata bids) private view returns (uint96) {
        if (bids.length == 0 || bids.length >= size) revert InvalidBid();
        bool[] memory seen = new bool[](size);
        uint256 weighted;
        uint256 weights;
        for (uint256 i; i < bids.length; ++i) {
            Bid calldata b = bids[i];
            if (b.buyer >= size || b.buyer == borrower || seen[b.buyer] || b.valuation == 0 ||
                b.requested == 0 || b.requested > SHARES || b.confirmed > b.requested) revert InvalidBid();
            if (i != 0 && (bids[i - 1].valuation < b.valuation ||
                (bids[i - 1].valuation == b.valuation && bids[i - 1].buyer >= b.buyer))) revert InvalidBid();
            seen[b.buyer] = true;
            uint256 weight = uint256(b.valuation) * b.requested;
            if (weight > uint256(members[b.buyer].deposit) * SHARES) revert InvalidBid();
            weights += weight;
            weighted += weight * b.valuation;
        }
        return uint96(weighted / weights);
    }

    function bindRWA(uint256 token, Bid[] calldata bids) external funding guarded {
        uint32 borrower = indexOf(msg.sender);
        Member storage m = members[borrower];
        if (m.deposit == 0 || pledges[borrower].bound || boundToken[token] ||
            address(issuer) == address(0)) revert InvalidState();
        uint96 value = _valuation(borrower, bids);
        for (uint256 i; i < bids.length; ++i) {
            Bid calldata b = bids[i];
            if (b.valuation >= value && b.confirmed != b.requested) revert InvalidBid();
            // A bid confirms both the price floor and the final allocation cap.
            _verify(b.buyer, sha256(abi.encodePacked(
                uint8(12), channel, borrower, token, b.buyer, b.valuation, b.requested, b.confirmed, value
            )), b.signature);
            if (b.confirmed != 0) {
                uint96 price = b.valuation > value ? b.valuation : value;
                offers[borrower].push(Offer(b.buyer, b.confirmed, price));
            }
        }
        m.credit = uint128(uint256(value) * alphaBps / 10_000);
        pledges[borrower] = Pledge(token, SHARES, 0, true);
        boundToken[token] = true;
        issuer.safeTransferFrom(msg.sender, address(this), token, SHARES, "");
        if (issuer.balanceOf(address(this), token) != SHARES) revert TransferFailed();
        emit Pledged(borrower, token, value, m.credit);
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

    // --- Bounded liquidation and independent withdrawals. ---

    uint32 public nextBorrower;
    uint128 private repayments;
    uint128 public shortfall;
    uint128 public totalClaims;
    mapping(uint32 => int128) private adjustment;
    mapping(uint32 => uint128) private purchaseDebits;
    mapping(uint32 => uint128) public unpaid;
    mapping(uint32 => uint128) public withdrawn;

    event DebtPaid(uint32 indexed borrower, uint256 amount);
    event Closed(uint128 totalClaims, uint128 shortfall);
    event Withdrawn(uint32 indexed member, uint128 amount);

    /// Repayment during a dispute cannot increase the budget for replay.
    function repay() external payable registering {
        uint32 i = indexOf(msg.sender);
        if (msg.value == 0 || uint128(adjustment[i]) + msg.value > members[i].credit) revert InvalidBalance();
        adjustment[i] += int128(uint128(msg.value));
        repayments += uint128(msg.value);
        emit DebtPaid(i, msg.value);
    }

    /// The certified/replayed payment balances are immutable during liquidation.
    function net(uint32 member) public view returns (int128) {
        return members[member].balance + adjustment[member];
    }

    function _purchase(uint32 borrower, Pledge storage asset, Offer storage offer, uint128 debt) private {
        int128 available = net(offer.buyer);
        if (available <= 0) return;
        uint256 funds = uint128(available);
        uint128 remaining = members[offer.buyer].deposit - purchaseDebits[offer.buyer];
        if (funds > remaining) funds = remaining;
        uint256 amount = offer.share < asset.unsold ? offer.share : asset.unsold;
        uint256 affordable = funds * SHARES / offer.price;
        if (amount > affordable) amount = affordable;
        // A share is indivisible. Any surplus from rounding goes to the borrower.
        uint256 needed = (uint256(debt) * SHARES + offer.price - 1) / offer.price;
        if (amount > needed) amount = needed;
        if (amount == 0) return;
        uint128 cost = uint128((amount * offer.price + SHARES - 1) / SHARES);
        purchaseDebits[offer.buyer] += cost;
        adjustment[offer.buyer] -= int128(cost);
        adjustment[borrower] += int128(cost);
        purchased[asset.token][offer.buyer] += uint32(amount);
        asset.unsold -= uint32(amount);
        emit Purchased(borrower, offer.buyer, uint32(amount), cost);
    }

    /// Each step consumes one bid or completes one borrower. No external
    /// recipient or token contract is called to advance channel closure.
    function liquidate(uint256 steps) external memberOnly {
        if (phase != Phase.Liquidating || steps == 0) revert InvalidState();
        for (uint256 k; k < steps && nextBorrower < size; ++k) {
            uint32 i = nextBorrower;
            int128 b = net(i);
            Pledge storage asset = pledges[i];
            if (b < 0 && asset.unsold != 0 && asset.nextBid < offers[i].length) {
                _purchase(i, asset, offers[i][asset.nextBid++], uint128(-b));
                continue;
            }
            if (b < 0) {
                unpaid[i] = uint128(-b);
                shortfall += unpaid[i];
            }
            ++nextBorrower;
        }
        if (nextBorrower == size) {
            totalClaims = deposits + repayments + shortfall;
            phase = Phase.Closed;
            emit Closed(totalClaims, shortfall);
        }
    }

    /// Later repayments increase the funded fraction of all positive claims.
    function cover(uint32 borrower) external payable {
        if (phase != Phase.Closed || msg.value == 0 || msg.value > unpaid[borrower]) revert InvalidBalance();
        unpaid[borrower] -= uint128(msg.value);
        shortfall -= uint128(msg.value);
        emit DebtPaid(borrower, msg.value);
    }

    /// Prototype loss allocation: all positive balances share a shortfall
    /// pro rata. Compute cumulative entitlements so withdrawals cannot race
    /// or strand a claim when more funds arrive. Round down to whole wei.
    function withdrawable(uint32 i) public view returns (uint128) {
        uint128 due;
        if (phase == Phase.Cancelled) {
            due = members[i].deposit;
        } else if (phase == Phase.Closed && net(i) > 0) {
            due = uint128(uint256(uint128(net(i))) * (totalClaims - shortfall) / totalClaims);
        }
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
        if (i == borrower && unpaid[i] == 0) {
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
