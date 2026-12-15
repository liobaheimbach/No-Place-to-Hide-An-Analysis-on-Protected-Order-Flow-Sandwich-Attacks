"""Validated identity and historical-state adapters for two-token pools.

Pool identifiers are recovered from their creation logs, then
protocol-specific historical state is read at the requested snapshot:

* V2: ``getReserves()``; active when both reserves are non-zero.
* V3: ``liquidity()``; active when current in-range liquidity is non-zero.
* V4: StateView ``getLiquidity(poolId)`` for the official PoolManager.
* V1, Balancer, Curve, DODO, Kyber, and Maverick: the canonical reserve,
  balance, or pool-state getter for that family; active when both returned
  sides are non-zero.

An unresolved identity or failed historical call stays unknown; it does not
count as an inactive pool.
"""

from __future__ import annotations

from collections import defaultdict
from typing import Any

import polars as pl

from rpc import run_rpc_calls


ZERO_ADDRESS = "0x0000000000000000000000000000000000000000"
WETH = "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2"

V2_TYPE = "v2_style_pair_created"
V3_TYPE = "v3_style_pool_created"
V4_TYPE = "uniswap_v4_initialize"

V1_TYPE = "v1_style_new_exchange"
BALANCER_V2_TYPE = "balancer_v2_pool_registered"
BALANCER_V3_TYPE = "balancer_v3_pool_registered"
CURVE_CRYPTO_TYPE = "curve_crypto_pool_deployed"
CURVE_FACTORY_TYPE = "curve_factory_plain_pool_deployed"
CURVE_META_TYPE = "curve_meta_pool_deployed"
CURVE_STABLENG_TYPE = "curve_stableng_plain_pool_deployed"
CURVE_TWOCRYPTO_TYPE = "curve_twocrypto_pool_deployed"
BANCOR_V3_TYPE = "bancor_v3_pool_created"
DODO_DVM_TYPE = "dodo_dvm_new_dvm"
DODO_DPP_TYPE = "dodo_dpp_new_dpp"
DODO_DSP_TYPE = "dodo_dsp_new_dsp"
DODO_GSP_TYPE = "dodo_gsp_new_gsp"
KYBER_DMM_TYPE = "kyber_dmm_pool_created"
KYBER_STATIC_TYPE = "kyber_static_pool_created"
MAVERICK_V1_TYPE = "maverick_v1_pool_created"
MAVERICK_V2_TYPE = "maverick_v2_pool_created"

IDENTIFIABLE_TYPES = {
    V1_TYPE,
    V2_TYPE,
    V3_TYPE,
    V4_TYPE,
    BALANCER_V2_TYPE,
    BALANCER_V3_TYPE,
    CURVE_CRYPTO_TYPE,
    CURVE_FACTORY_TYPE,
    CURVE_META_TYPE,
    CURVE_STABLENG_TYPE,
    CURVE_TWOCRYPTO_TYPE,
    BANCOR_V3_TYPE,
    DODO_DVM_TYPE,
    DODO_DPP_TYPE,
    DODO_DSP_TYPE,
    DODO_GSP_TYPE,
    KYBER_DMM_TYPE,
    KYBER_STATIC_TYPE,
    MAVERICK_V1_TYPE,
    MAVERICK_V2_TYPE,
}

# Every identifiable family has a historical activity adapter.  The separate
# name lets downstream analyzers distinguish an unsupported identity from a
# supported state call that failed at a particular block.
SUPPORTED_TYPES = set(IDENTIFIABLE_TYPES)

V1_TOPIC = "0x9d42cb017eb05bd8944ab536a8b35bc68085931dd5f4356489801453923953f9"
V2_TOPIC = "0x0d3648bd0f6ba80134a33ba9275ac585d9d315f0ad8355cddefde31afa28d0e9"
V3_TOPIC = "0x783cca1c0412dd0d695e784568c96da2e9c22ff989357a2e8b1d9b2b4e6b7118"
V4_TOPIC = "0xdd466e674ea557f56295e2d0218a125ea4b4f0f6f3307b95f85e6110838d6438"
BALANCER_V2_TOPIC = "0x3c13bc30b8e878c53fd2a36b679409c073afd75950be43d8858768e956fbc20e"
BALANCER_V3_TOPIC = "0xbc1561eeab9f40962e2fb827a7ff9c7cdb47a9d7c84caeefa4ed90e043842dad"
CURVE_CRYPTO_TOPIC = "0x0394cb40d7dbe28dad1d4ee890bdd35bbb0d89e17924a80a542535e83d54ba14"
CURVE_FACTORY_TOPIC = "0x5b4a28c940282b5bf183df6a046b8119cf6edeb62859f75e835eb7ba834cce8d"
CURVE_META_TOPIC = "0x01f31cd2abdeb4e5e10ba500f2db0f937d9e8c735ab04681925441b4ea37eda5"
CURVE_STABLENG_TOPIC = "0xd1d60d4611e4091bb2e5f699eeb79136c21ac2305ad609f3de569afc3471eecc"
CURVE_TWOCRYPTO_TOPIC = "0x8152a3037e3dc54154ad0d2cadb1cf7e1d1b9e2b625faa3dfb4fe03d609102ca"
BANCOR_V3_TOPIC = "0x4f2ce4e40f623ca765fc0167a25cb7842ceaafb8d82d3dec26ca0d0e0d2d4896"
DODO_DVM_TOPIC = "0xaf5c5f12a80fc937520df6fcaed66262a4cc775e0f3fceaf7a7cfe476d9a751d"
DODO_DPP_TOPIC = "0x8494fe594cd5087021d4b11758a2bbc7be28a430e94f2b268d668e5991ed3b8a"
DODO_DSP_TOPIC = "0xbc1083a2c1c5ef31e13fb436953d22b47880cf7db279c2c5666b16083afd6b9d"
DODO_GSP_TOPIC = "0x9f20c9f8d79582ed814449029f45414a72f448edaa021dc66ebaa8855dbebf44"
KYBER_DMM_TOPIC = "0xfc574402c445e75f2b79b67884ff9c662244dce454c5ae68935fcd0bebb7c8ff"
KYBER_STATIC_TOPIC = "0xb6bce363b712c921bead4bcc977289440eb6172eb89e258e3a25bd49ca806de6"
MAVERICK_V1_TOPIC = "0x9b3fb3a17b4e94eb4d1217257372dcc712218fcd4bc1c28482bd8a6804a7c775"
MAVERICK_V2_TOPIC = "0x848331e408557f4b7eb6561ca1c18a3ac43004fbe64b8b5bce613855cfdf22d2"
TRANSFER_TOPIC = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"

TOPICS = {
    V1_TYPE: V1_TOPIC,
    V2_TYPE: V2_TOPIC,
    V3_TYPE: V3_TOPIC,
    V4_TYPE: V4_TOPIC,
    BALANCER_V2_TYPE: BALANCER_V2_TOPIC,
    BALANCER_V3_TYPE: BALANCER_V3_TOPIC,
    CURVE_CRYPTO_TYPE: CURVE_CRYPTO_TOPIC,
    CURVE_FACTORY_TYPE: CURVE_FACTORY_TOPIC,
    CURVE_META_TYPE: CURVE_META_TOPIC,
    CURVE_STABLENG_TYPE: CURVE_STABLENG_TOPIC,
    CURVE_TWOCRYPTO_TYPE: CURVE_TWOCRYPTO_TOPIC,
    BANCOR_V3_TYPE: BANCOR_V3_TOPIC,
    DODO_DVM_TYPE: DODO_DVM_TOPIC,
    DODO_DPP_TYPE: DODO_DPP_TOPIC,
    DODO_DSP_TYPE: DODO_DSP_TOPIC,
    DODO_GSP_TYPE: DODO_GSP_TOPIC,
    KYBER_DMM_TYPE: KYBER_DMM_TOPIC,
    KYBER_STATIC_TYPE: KYBER_STATIC_TOPIC,
    MAVERICK_V1_TYPE: MAVERICK_V1_TOPIC,
    MAVERICK_V2_TYPE: MAVERICK_V2_TOPIC,
}

GET_RESERVES_SELECTOR = "0x0902f1ac"
LIQUIDITY_SELECTOR = "0x1a686502"
V4_GET_LIQUIDITY_SELECTOR = "0xfa6793d5"
BALANCES_SELECTOR = "0x4903b0d1"
BALANCER_V3_LIVE_BALANCES_SELECTOR = "0x535cfd8a"
DODO_GET_VAULT_RESERVE_SELECTOR = "0x36223ce9"
MAVERICK_GET_STATE_SELECTOR = "0x1865c57d"
MAVERICK_V1_BALANCE_A_SELECTOR = "0x75bbbd73"
MAVERICK_V1_BALANCE_B_SELECTOR = "0xfa158509"
KYBER_ELASTIC_LIQUIDITY_STATE_SELECTOR = "0xab612f2b"
BUTTONSWAP_LIQUIDITY_BALANCES_SELECTOR = "0x976bf416"
BANCOR_TRADING_LIQUIDITY_SELECTOR = "0x8ed8225a"
BANCOR_TRADING_ENABLED_SELECTOR = "0xbedf9525"
ERC20_BALANCE_OF_SELECTOR = "0x70a08231"
COINS_SELECTOR = "0xc6610657"
MINTER_SELECTOR = "0x07546172"
TOKEN_SELECTOR = "0xfc0c546a"
GET_POOL_TOKENS_SELECTOR = "0xf94d4668"
V4_STATE_VIEW = "0x7ffe42c4a5deea5b0fec41c94c136cf115597227"
V4_POOL_MANAGER = "0x000000000004444c5dc75cb358380d2e3de08a90"
BANCOR_NETWORK = "0xeef417e1d5cc832e619ae18d2f140de2999dd4fb"
BANCOR_NETWORK_INFO = "0x8e303d296851b320e6a697bacb979d13c9d6e760"
BNT = "0x1f573d6fb3f13d689ff844b4ce37794d79a7ff1c"

# The generic PairCreated/PoolCreated topics are shared by protocols with
# different state interfaces.  These factory sets were validated against the
# actual candidate contracts and their creation transactions in this dataset.
KYBER_ELASTIC_FACTORIES = {
    "0x5f1dddbf348ac2fbe22a163e30f99f9ece3dd50a",  # first factory
    "0xc7a590291e07b9fe9e64b86c58fd8fc764308c4a",  # second factory
}
BUTTONSWAP_FACTORIES = {
    "0xb8de4ab6c65e274630f5279f74eb69b66327ce50",
}
# These genuine PairCreated pools do not implement Uniswap V2 getReserves().
# Their two token-custody balances were checked against each protocol's own
# reserve getters at every snapshot used by this analysis.
NONSTANDARD_V2_CUSTODY_FACTORIES = {
    "0x467c9776a6a5cf752f00177c48dba8471aefccb1",  # EdgeSwap
    "0xa1d38e47c3773d2b188625b9d73a84535046fb55",  # MoneyDEX
    "0x799410028aa37cfe86e233839024d247c592d921",
    "0xe51a5094eec8ee010d7f51cec57a9f0929232897",
    "0x8f2164304739a572bf280810dc1a150676130f7d",
    "0x3cf2069d0907cdba80a4035aebb94c2ec9394a2a",
    "0x1fb82079429fb6f22d6d19f7ac080f02a4d3fef9",
    "0x7405e2b8d5204881fc39a93894e5ba3f32bc5444",
    "0x0f423a46414d768a2451e76fcb25106dea7681d5",
    "0x0ecca914944b8b027f0d56cbaaf985888b09bbdb",
    "0x92211712508542fb1583e34fc4679f5fffd7ec90",
    "0x8361ed18ae2a8753d0f56ba2b167cb4054931209",
}
ZKSWAP_FACTORIES = {
    "0x661121ae41ede3f6fecded922c59acc19a3ea9b3",  # V1
    "0xd2cbdcd7c6b3152bdff6549c208052e4dbcd575d",  # V2
    "0xc07f850b60e0eed49a09e455b01a869c25963735",  # V2
}
SPURIOUS_V2_EMITTERS = {
    "0x07c2de9f8d988d12a93788747e9ea46270f7764e",
    "0x705ec127f3c68dfd0809f4b71dc288487ea2c582",
    "0x850f2c4a1c0593f2d129d43b78cced615847c825",
    "0x9a84822fd095dbca193a50532a45e6cfda49bb69",
    "0xb51b460242ca693b401b3b522fa5a4753e45e2fc",
    "0xbae98194cce45cd493441ce546626730962f3daa",
    "0xcbf6f4a27313fc21b1601dcbb2e98fb7202642af",
    "0xe570943ff97a22bbb42abeca03f3836b8e8b5b89",
    "0xe665b998c29bfccc29070c0710b71da433365d83",
    "0xfba215c2a2838309c1664c8a08a53759c6dec43d",
    "0xfc5b98c93ebe104c4fcce411a235396fbfb25763",
}


def normalize_token(value: str | None) -> str | None:
    if value is None:
        return None
    token = value.strip().lower()
    return WETH if token == ZERO_ADDRESS else token


def pair_key(token0: str | None, token1: str | None) -> tuple[str, str] | None:
    token0 = normalize_token(token0)
    token1 = normalize_token(token1)
    if token0 is None or token1 is None:
        return None
    return tuple(sorted((token0, token1)))


def address_topic(address: str) -> str:
    return "0x" + address.removeprefix("0x").lower().rjust(64, "0")


def parse_rpc_int(value: Any) -> int:
    if isinstance(value, int):
        return value
    if isinstance(value, str):
        return int(value, 16) if value.startswith("0x") else int(value)
    raise ValueError(f"invalid RPC integer: {value!r}")


def rpc_result(item: dict[str, Any]) -> tuple[Any | None, str | None]:
    if "error" in item:
        error = item["error"]
        if isinstance(error, dict):
            return None, str(error.get("message", error))
        return None, str(error)
    return item.get("result"), None


def make_creation_log_calls(
    candidates: pl.DataFrame,
) -> tuple[list[dict[str, Any]], dict[tuple[Any, ...], list[int]]]:
    validate_creation_candidates(candidates)
    supported = candidates.filter(pl.col("pool_type").is_in(IDENTIFIABLE_TYPES))
    grouped: dict[tuple[Any, ...], list[int]] = defaultdict(list)
    for row in supported.iter_rows(named=True):
        key = (
            "creation",
            row["pool_type"],
            int(row["block_number"]),
            int(row["tx_index"]),
            row["token0"].lower(),
            row["token1"].lower(),
        )
        grouped[key].append(int(row["creation_row_id"]))

    calls = []
    for key in grouped:
        _, pool_type, block, _, token0, token1 = key
        if pool_type == V4_TYPE:
            topics: list[str | None] = [
                TOPICS[pool_type],
                None,
                address_topic(token0),
                address_topic(token1),
            ]
        elif pool_type in {V2_TYPE, V3_TYPE, KYBER_DMM_TYPE, KYBER_STATIC_TYPE}:
            topics = [
                TOPICS[pool_type],
                address_topic(token0),
                address_topic(token1),
            ]
        elif pool_type == V1_TYPE:
            token = token1 if token0 == ZERO_ADDRESS else token0
            topics = [TOPICS[pool_type], address_topic(token)]
        else:
            # These ABIs keep their token addresses in unindexed event data,
            # or (Balancer) do not include them.  The transaction index and
            # decoded token pair are checked before a row is accepted.
            topics = [TOPICS[pool_type]]
        calls.append(
            {
                "key": key,
                "method": "eth_getLogs",
                "params": [
                    {
                        "fromBlock": hex(block),
                        "toBlock": hex(block),
                        "topics": topics,
                    }
                ],
            }
        )
    return calls, grouped


def validate_creation_candidates(candidates: pl.DataFrame) -> None:
    """Fail early on malformed or ambiguous creation-table input."""
    required = {
        "creation_row_id",
        "pool_type",
        "block_number",
        "tx_index",
        "token0",
        "token1",
    }
    missing = required - set(candidates.columns)
    if missing:
        raise ValueError(
            "creation candidates are missing column(s): "
            + ", ".join(sorted(missing))
        )
    if candidates["creation_row_id"].n_unique() != candidates.height:
        raise ValueError("creation_row_id must be unique")

    for row in candidates.iter_rows(named=True):
        creation_id = int(row["creation_row_id"])
        if int(row["block_number"]) < 0 or int(row["tx_index"]) < 0:
            raise ValueError(f"creation row {creation_id} has a negative block/index")
        for column in ("token0", "token1"):
            value = str(row[column]).lower()
            if (
                len(value) != 42
                or not value.startswith("0x")
                or any(char not in "0123456789abcdef" for char in value[2:])
            ):
                raise ValueError(
                    f"creation row {creation_id} has an invalid {column}"
                )


def data_word(data: str, index: int) -> str:
    start = index * 64
    word = data[start : start + 64]
    if len(word) != 64:
        raise ValueError(f"event data has no complete word {index}")
    int(word, 16)
    return word.lower()


def word_address(word: str) -> str:
    if len(word) != 64:
        raise ValueError("ABI address word is not 32 bytes")
    if int(word[:24], 16) != 0:
        raise ValueError("ABI address has non-zero high bytes")
    return "0x" + word[-40:].lower()


def topic_address(topics: list[str], index: int) -> str:
    try:
        topic = topics[index].removeprefix("0x")
    except IndexError as exc:
        raise ValueError(f"event has no topic {index}") from exc
    if len(topic) != 64:
        raise ValueError(f"topic {index} is not 32 bytes")
    return word_address(topic)


def dynamic_address_array(data: str, head_index: int) -> list[str]:
    offset = int(data_word(data, head_index), 16)
    if offset % 32:
        raise ValueError("dynamic address-array offset is not word aligned")
    length_index = offset // 32
    length = int(data_word(data, length_index), 16)
    if length > 256:
        raise ValueError(f"implausible dynamic address-array length: {length}")
    return [
        word_address(data_word(data, length_index + 1 + index))
        for index in range(length)
    ]


def dynamic_uint_array(data: str, head_index: int) -> list[int]:
    offset = int(data_word(data, head_index), 16)
    if offset % 32:
        raise ValueError("dynamic uint-array offset is not word aligned")
    length_index = offset // 32
    length = int(data_word(data, length_index), 16)
    if length > 256:
        raise ValueError(f"implausible dynamic uint-array length: {length}")
    return [
        int(data_word(data, length_index + 1 + index), 16)
        for index in range(length)
    ]


def abi_address_argument(address: str) -> str:
    value = address.removeprefix("0x").lower()
    if len(value) != 40 or any(char not in "0123456789abcdef" for char in value):
        raise ValueError(f"invalid ABI address argument: {address!r}")
    return value.rjust(64, "0")


def abi_uint_argument(value: int) -> str:
    if value < 0 or value >= 2**256:
        raise ValueError(f"invalid ABI uint256 argument: {value}")
    return f"{value:064x}"


def balancer_v3_tokens(data: str) -> list[str]:
    """Decode token_config[].token from Balancer V3 PoolRegistered data."""
    offset = int(data_word(data, 0), 16)
    if offset % 32:
        raise ValueError("Balancer token_config offset is not word aligned")
    length_index = offset // 32
    length = int(data_word(data, length_index), 16)
    if length > 256:
        raise ValueError(f"implausible Balancer token_config length: {length}")
    # Each TokenConfig is the static tuple (address,uint8,address,bool).
    return [
        word_address(data_word(data, length_index + 1 + 4 * index))
        for index in range(length)
    ]


def decode_creation_log(pool_type: str, log: dict[str, Any]) -> dict[str, Any]:
    data = str(log.get("data", "")).removeprefix("0x")
    topics = [str(value).lower() for value in log.get("topics", [])]
    emitter = str(log.get("address", "")).lower()
    expected_topic = TOPICS.get(pool_type)
    if expected_topic is None:
        raise ValueError(f"unsupported creation identity type: {pool_type}")
    if not topics or topics[0] != expected_topic:
        raise ValueError(f"unexpected topic0 for {pool_type}")

    token0: str | None = None
    token1: str | None = None
    identity_kind = "pool_address"
    recovery_method = "creation_event_pool_address"
    pool_id: str | None = None

    if pool_type == V1_TYPE:
        identifier = topic_address(topics, 2)
        token0 = topic_address(topics, 1)
        token1 = ZERO_ADDRESS
        fee = None
    elif pool_type == V2_TYPE:
        identifier = word_address(data_word(data, 0))
        token0 = topic_address(topics, 1)
        token1 = topic_address(topics, 2)
        fee = None
    elif pool_type == V3_TYPE:
        identifier = word_address(data_word(data, 1))
        token0 = topic_address(topics, 1)
        token1 = topic_address(topics, 2)
        if len(topics) < 4:
            raise ValueError("V3 PoolCreated log has no fee topic")
        fee = int(topics[3], 16)
    elif pool_type == V4_TYPE:
        if len(topics) < 4:
            raise ValueError("V4 Initialize topics are too short")
        identifier = topics[1]
        if len(identifier) != 66:
            raise ValueError("V4 pool ID is not bytes32")
        token0 = topic_address(topics, 2)
        token1 = topic_address(topics, 3)
        fee = int(data_word(data, 0), 16)
        identity_kind = "pool_id"
        pool_id = identifier
        recovery_method = "creation_event_pool_id"
    elif pool_type == BALANCER_V2_TYPE:
        identifier = topic_address(topics, 2)
        pool_id = topics[1]
        if len(pool_id) != 66:
            raise ValueError("Balancer V2 pool ID is not bytes32")
        fee = None
    elif pool_type == BALANCER_V3_TYPE:
        identifier = topic_address(topics, 1)
        tokens = balancer_v3_tokens(data)
        if len(tokens) == 2:
            token0, token1 = tokens
        fee = None
    elif pool_type == CURVE_CRYPTO_TYPE:
        # The Curve CryptoSwap factory event (CryptoPoolDeployed) exposes the
        # dedicated LP token, not the swap contract.  A second-stage minter()
        # call below resolves the physical pool and validates its two coins.
        identifier = word_address(data_word(data, 0))
        token0 = word_address(data_word(data, 1))
        token1 = word_address(data_word(data, 2))
        fee = None
        identity_kind = "lp_token_surrogate"
        recovery_method = "creation_event_lp_token_surrogate"
    elif pool_type == CURVE_FACTORY_TYPE:
        # The Curve plain-pool factory event (PlainPoolDeployed) contains a
        # fixed address[4] coin array but omits the deployed pool.  Receipt
        # recovery below identifies the pool's zero-mint emitter and validates
        # coins(0/1).
        tokens = [
            word_address(data_word(data, index)) for index in range(4)
        ]
        tokens = [token for token in tokens if token != ZERO_ADDRESS]
        if len(tokens) == 2:
            token0, token1 = tokens
        identifier = None
        fee = None
        identity_kind = None
        recovery_method = None
    elif pool_type == CURVE_META_TYPE:
        # MetaPoolDeployed exposes the new coin and base-pool contract, not
        # necessarily the base pool's LP token recorded in the pair table.
        # The physical pool and exact pair are validated from its receipt.
        token0 = word_address(data_word(data, 0))
        identifier = None
        fee = None
        identity_kind = None
        recovery_method = None
    elif pool_type == CURVE_STABLENG_TYPE:
        tokens = dynamic_address_array(data, 0)
        if len(tokens) == 2:
            token0, token1 = tokens
        identifier = None
        fee = None
        identity_kind = None
        recovery_method = None
    elif pool_type == CURVE_TWOCRYPTO_TYPE:
        identifier = word_address(data_word(data, 0))
        token0 = word_address(data_word(data, 3))
        token1 = word_address(data_word(data, 4))
        fee = None
    elif pool_type == BANCOR_V3_TYPE:
        if emitter != BANCOR_NETWORK:
            raise ValueError("Bancor PoolCreated emitter is not BancorNetwork")
        # Bancor calls the base token itself the logical pool.  topic2 is the
        # creation-time PoolCollection; state is queried through the
        # migration-aware NetworkInfo facade below.
        identifier = topic_address(topics, 1)
        collection = topic_address(topics, 2)
        if collection == ZERO_ADDRESS:
            raise ValueError("Bancor PoolCreated collection is zero")
        token0 = identifier
        token1 = BNT
        fee = None
        identity_kind = "bancor_v3_logical_pool"
        recovery_method = "bancor_network_pool_and_collection_event"
    elif pool_type in {
        DODO_DVM_TYPE,
        DODO_DPP_TYPE,
        DODO_DSP_TYPE,
        DODO_GSP_TYPE,
    }:
        token0 = word_address(data_word(data, 0))
        token1 = word_address(data_word(data, 1))
        identifier = word_address(data_word(data, 3))
        fee = None
    elif pool_type == MAVERICK_V1_TYPE:
        identifier = word_address(data_word(data, 0))
        token0 = word_address(data_word(data, 6))
        token1 = word_address(data_word(data, 7))
        fee = None
    elif pool_type == MAVERICK_V2_TYPE:
        identifier = word_address(data_word(data, 0))
        token0 = word_address(data_word(data, 7))
        token1 = word_address(data_word(data, 8))
        fee = None
    else:  # KYBER_DMM_TYPE, KYBER_STATIC_TYPE
        identifier = word_address(data_word(data, 0))
        token0 = topic_address(topics, 1)
        token1 = topic_address(topics, 2)
        fee = None
    return {
        "candidate_pool": identifier.lower() if identifier is not None else None,
        "candidate_pool_id": pool_id,
        "candidate_emitter": emitter,
        "candidate_fee": fee,
        "creation_log_index": parse_rpc_int(log["logIndex"]),
        "creation_tx_hash": str(log.get("transactionHash", "")).lower() or None,
        "creation_event_identifier": (
            identifier.lower() if identifier is not None else None
        ),
        "event_token0": token0,
        "event_token1": token1,
        "candidate_identity_kind": identity_kind,
        "identifier_recovery_method": recovery_method,
    }


def empty_identifier(error: str) -> dict[str, Any]:
    return {
        "candidate_pool": None,
        "candidate_pool_id": None,
        "candidate_emitter": None,
        "candidate_fee": None,
        "creation_log_index": None,
        "creation_tx_hash": None,
        "creation_event_identifier": None,
        "event_token0": None,
        "event_token1": None,
        "candidate_identity_kind": None,
        "identifier_recovery_method": None,
        "identifier_error": error,
    }


def rpc_address(value: Any) -> str:
    if not isinstance(value, str):
        raise ValueError("eth_call address result is not hex")
    data = value.removeprefix("0x")
    if len(data) < 64:
        raise ValueError("eth_call address result is too short")
    return word_address(data[:64])


def validate_balancer_v2_pool_tokens(
    rpc_url: str,
    candidates_by_id: dict[int, dict[str, Any]],
    decoded_by_id: dict[int, dict[str, Any]],
    batch_size: int,
    workers: int,
) -> None:
    """Validate Balancer V2 PoolIds against Vault getPoolTokens()."""
    pending_ids = [
        creation_id
        for creation_id, row in candidates_by_id.items()
        if row["pool_type"] == BALANCER_V2_TYPE
        and decoded_by_id.get(creation_id, {}).get("identifier_error") is None
        and decoded_by_id.get(creation_id, {}).get("candidate_pool") is not None
    ]
    if not pending_ids:
        return

    calls: dict[tuple[Any, ...], dict[str, Any]] = {}
    for creation_id in pending_ids:
        row = candidates_by_id[creation_id]
        decoded = decoded_by_id[creation_id]
        emitter = decoded["candidate_emitter"]
        pool_id = decoded["candidate_pool_id"]
        block = int(row["block_number"])
        key = ("balancer_v2_tokens", emitter, pool_id, block)
        calls[key] = {
            "key": key,
            "method": "eth_call",
            "params": [
                {
                    "to": emitter,
                    "data": GET_POOL_TOKENS_SELECTOR + pool_id.removeprefix("0x"),
                },
                hex(block),
            ],
        }
    results = run_rpc_calls(
        rpc_url,
        list(calls.values()),
        batch_size,
        workers,
        "Balancer V2 token validation",
    )

    for creation_id in pending_ids:
        row = candidates_by_id[creation_id]
        decoded = decoded_by_id[creation_id]
        emitter = decoded["candidate_emitter"]
        pool_id = decoded["candidate_pool_id"]
        block = int(row["block_number"])
        value, error = rpc_result(
            results[("balancer_v2_tokens", emitter, pool_id, block)]
        )
        if error is not None or not isinstance(value, str):
            decoded["candidate_pool"] = None
            decoded["identifier_error"] = (
                f"Balancer getPoolTokens failed: {error or 'invalid result'}"
            )
            continue
        try:
            tokens = dynamic_address_array(value.removeprefix("0x"), 0)
        except ValueError as exc:
            decoded["candidate_pool"] = None
            decoded["identifier_error"] = (
                f"invalid Balancer getPoolTokens result: {exc}"
            )
            continue
        pool_address = decoded["candidate_pool"]
        external_tokens = [token for token in tokens if token != pool_address]
        if len(external_tokens) != 2 or pair_key(*external_tokens) != pair_key(
            row["token0"], row["token1"]
        ):
            decoded["candidate_pool"] = None
            decoded["identifier_error"] = (
                "Balancer getPoolTokens external assets do not match candidate pair"
            )
            continue
        decoded["event_token0"], decoded["event_token1"] = external_tokens
        decoded["identifier_recovery_method"] = (
            "creation_event_pool_id_address_with_getPoolTokens_validation"
        )


def recover_ambiguous_balancer_v2_logs(
    rpc_url: str,
    candidates_by_id: dict[int, dict[str, Any]],
    decoded_by_id: dict[int, dict[str, Any]],
    options_by_id: dict[int, list[dict[str, Any]]],
    batch_size: int,
    workers: int,
) -> None:
    """Assign multi-pool Balancer receipts by their historical token sets.

    ``PoolRegistered`` does not include the pool assets.  When one transaction
    registers multiple pools, every event matches the same topic query and a
    cardinality check alone cannot map creation-table rows to PoolIds.  Query
    each PoolId's token set, group by the candidate pair, then assign stable
    log-order matches to stable creation-row order.
    """

    if not options_by_id:
        return

    option_by_key: dict[tuple[str, str, int, int], dict[str, Any]] = {}
    calls: dict[tuple[Any, ...], dict[str, Any]] = {}
    for creation_id, options in options_by_id.items():
        block = int(candidates_by_id[creation_id]["block_number"])
        for option in options:
            emitter = option["candidate_emitter"]
            pool_id = option["candidate_pool_id"]
            log_index = int(option["creation_log_index"])
            option_key = (emitter, pool_id, log_index, block)
            option_by_key[option_key] = option
            call_key = ("balancer_v2_tokens", emitter, pool_id, block)
            calls[call_key] = {
                "key": call_key,
                "method": "eth_call",
                "params": [
                    {
                        "to": emitter,
                        "data": GET_POOL_TOKENS_SELECTOR
                        + pool_id.removeprefix("0x"),
                    },
                    hex(block),
                ],
            }

    results = run_rpc_calls(
        rpc_url,
        list(calls.values()),
        batch_size,
        workers,
        "Ambiguous Balancer V2 token sets",
    )
    option_pairs: dict[tuple[str, str, int, int], tuple[str, str] | None] = {}
    option_tokens: dict[tuple[str, str, int, int], list[str]] = {}
    for option_key, option in option_by_key.items():
        emitter, pool_id, _, block = option_key
        value, error = rpc_result(
            results[("balancer_v2_tokens", emitter, pool_id, block)]
        )
        if error is not None or not isinstance(value, str):
            option_pairs[option_key] = None
            continue
        try:
            tokens = dynamic_address_array(value.removeprefix("0x"), 0)
        except ValueError:
            option_pairs[option_key] = None
            continue
        external_tokens = [
            token for token in tokens if token != option["candidate_pool"]
        ]
        if len(external_tokens) != 2:
            option_pairs[option_key] = None
            continue
        option_pairs[option_key] = pair_key(*external_tokens)
        option_tokens[option_key] = external_tokens

    ids_by_transaction: dict[tuple[int, int], list[int]] = defaultdict(list)
    for creation_id in options_by_id:
        row = candidates_by_id[creation_id]
        ids_by_transaction[
            (int(row["block_number"]), int(row["tx_index"]))
        ].append(creation_id)

    for creation_ids in ids_by_transaction.values():
        option_keys = sorted(
            {
                (
                    option["candidate_emitter"],
                    option["candidate_pool_id"],
                    int(option["creation_log_index"]),
                    int(candidates_by_id[creation_id]["block_number"]),
                )
                for creation_id in creation_ids
                for option in options_by_id[creation_id]
            },
            key=lambda key: key[2],
        )
        ids_by_pair: dict[tuple[str, str], list[int]] = defaultdict(list)
        for creation_id in creation_ids:
            row = candidates_by_id[creation_id]
            ids_by_pair[pair_key(row["token0"], row["token1"])].append(
                creation_id
            )
        for expected_pair, pair_creation_ids in ids_by_pair.items():
            matches = [
                key for key in option_keys if option_pairs.get(key) == expected_pair
            ]
            if len(matches) != len(pair_creation_ids):
                message = (
                    "Balancer multi-registration token matching found "
                    f"{len(matches)} log(s) for {len(pair_creation_ids)} "
                    "creation row(s)"
                )
                for creation_id in pair_creation_ids:
                    decoded_by_id[creation_id] = empty_identifier(message)
                continue
            for creation_id, option_key in zip(
                sorted(pair_creation_ids), matches, strict=True
            ):
                decoded = dict(option_by_key[option_key])
                decoded["event_token0"], decoded["event_token1"] = (
                    option_tokens[option_key]
                )
                decoded["identifier_recovery_method"] = (
                    "multi_registration_pool_id_with_getPoolTokens_validation"
                )
                decoded["identifier_error"] = None
                decoded_by_id[creation_id] = decoded


def recover_curve_crypto_minters(
    rpc_url: str,
    candidates_by_id: dict[int, dict[str, Any]],
    decoded_by_id: dict[int, dict[str, Any]],
    batch_size: int,
    workers: int,
) -> None:
    """Resolve Curve CryptoSwap LP tokens to physical swap contracts."""
    pending_ids = [
        creation_id
        for creation_id, row in candidates_by_id.items()
        if row["pool_type"] == CURVE_CRYPTO_TYPE
        and decoded_by_id.get(creation_id, {}).get("identifier_error") is None
        and decoded_by_id.get(creation_id, {}).get("candidate_pool") is not None
    ]
    if not pending_ids:
        return

    minter_calls: dict[tuple[Any, ...], dict[str, Any]] = {}
    for creation_id in pending_ids:
        row = candidates_by_id[creation_id]
        lp_token = decoded_by_id[creation_id]["candidate_pool"]
        block = int(row["block_number"])
        key = ("curve_crypto_minter", lp_token, block)
        minter_calls[key] = {
            "key": key,
            "method": "eth_call",
            "params": [
                {"to": lp_token, "data": MINTER_SELECTOR},
                hex(block),
            ],
        }
    minter_results = run_rpc_calls(
        rpc_url,
        list(minter_calls.values()),
        batch_size,
        workers,
        "Curve Crypto minters",
    )

    pools_by_id: dict[int, str] = {}
    coin_calls: dict[tuple[Any, ...], dict[str, Any]] = {}
    for creation_id in pending_ids:
        row = candidates_by_id[creation_id]
        decoded = decoded_by_id[creation_id]
        lp_token = decoded["candidate_pool"]
        block = int(row["block_number"])
        value, error = rpc_result(
            minter_results[("curve_crypto_minter", lp_token, block)]
        )
        if error is not None:
            decoded["candidate_pool"] = None
            decoded["identifier_error"] = f"LP minter() failed: {error}"
            continue
        try:
            pool = rpc_address(value)
        except ValueError as exc:
            decoded["candidate_pool"] = None
            decoded["identifier_error"] = f"invalid LP minter(): {exc}"
            continue
        if pool == ZERO_ADDRESS:
            decoded["candidate_pool"] = None
            decoded["identifier_error"] = "LP minter() returned the zero address"
            continue
        pools_by_id[creation_id] = pool
        for coin_index in (0, 1):
            key = ("curve_crypto_coin", pool, block, coin_index)
            coin_calls[key] = {
                "key": key,
                "method": "eth_call",
                "params": [
                    {
                        "to": pool,
                        "data": COINS_SELECTOR + f"{coin_index:064x}",
                    },
                    hex(block),
                ],
            }
        token_key = ("curve_crypto_token", pool, block)
        coin_calls[token_key] = {
            "key": token_key,
            "method": "eth_call",
            "params": [
                {"to": pool, "data": TOKEN_SELECTOR},
                hex(block),
            ],
        }
    if not coin_calls:
        return
    coin_results = run_rpc_calls(
        rpc_url,
        list(coin_calls.values()),
        batch_size,
        workers,
        "Curve Crypto pool validation",
    )

    for creation_id, pool in pools_by_id.items():
        row = candidates_by_id[creation_id]
        block = int(row["block_number"])
        coins: list[str] = []
        errors: list[str] = []
        for coin_index in (0, 1):
            value, error = rpc_result(
                coin_results[("curve_crypto_coin", pool, block, coin_index)]
            )
            if error is not None:
                errors.append(error)
                continue
            try:
                coins.append(rpc_address(value))
            except ValueError as exc:
                errors.append(str(exc))
        decoded = decoded_by_id[creation_id]
        token_value, token_error = rpc_result(
            coin_results[("curve_crypto_token", pool, block)]
        )
        try:
            pool_lp_token = (
                rpc_address(token_value) if token_error is None else None
            )
        except ValueError as exc:
            pool_lp_token = None
            errors.append(str(exc))
        expected_lp_token = decoded["creation_event_identifier"]
        if len(coins) != 2 or pair_key(*coins) != pair_key(
            row["token0"], row["token1"]
        ) or pool_lp_token != expected_lp_token:
            decoded["candidate_pool"] = None
            if token_error is not None:
                errors.append(token_error)
            detail = "; ".join(errors[:3]) or (
                "decoded coins or pool token do not match"
            )
            decoded["identifier_error"] = (
                f"Curve Crypto physical-pool validation failed: {detail}"
            )
            continue
        decoded["candidate_pool"] = pool
        decoded["candidate_identity_kind"] = "pool_address"
        decoded["identifier_recovery_method"] = (
            "creation_event_lp_token_minter_with_coins_validation"
        )
        decoded["identifier_error"] = None


def recover_stableng_receipt_emitters(
    rpc_url: str,
    candidates_by_id: dict[int, dict[str, Any]],
    decoded_by_id: dict[int, dict[str, Any]],
    batch_size: int,
    workers: int,
) -> None:
    """Resolve Curve pools omitted from events via validated receipt emitters."""
    pending_ids = [
        creation_id
        for creation_id, row in candidates_by_id.items()
        if row["pool_type"] in {
            CURVE_FACTORY_TYPE,
            CURVE_META_TYPE,
            CURVE_STABLENG_TYPE,
        }
        and decoded_by_id.get(creation_id, {}).get("identifier_error") is None
        and decoded_by_id.get(creation_id, {}).get("candidate_pool") is None
    ]
    if not pending_ids:
        return

    receipt_calls: dict[str, dict[str, Any]] = {}
    for creation_id in pending_ids:
        tx_hash = decoded_by_id[creation_id].get("creation_tx_hash")
        if not tx_hash:
            decoded_by_id[creation_id]["identifier_error"] = (
                "creation log has no transaction hash"
            )
            continue
        receipt_calls[tx_hash] = {
            "key": ("creation_receipt", tx_hash),
            "method": "eth_getTransactionReceipt",
            "params": [tx_hash],
        }
    if not receipt_calls:
        return
    receipt_results = run_rpc_calls(
        rpc_url,
        list(receipt_calls.values()),
        batch_size,
        workers,
        "Curve creation receipts",
    )

    emitters_by_id: dict[int, list[str]] = {}
    coin_calls: dict[tuple[Any, ...], dict[str, Any]] = {}
    zero_topic = "0x" + "0" * 64
    for creation_id in pending_ids:
        decoded = decoded_by_id[creation_id]
        tx_hash = decoded.get("creation_tx_hash")
        if not tx_hash or ("creation_receipt", tx_hash) not in receipt_results:
            continue
        receipt, error = rpc_result(receipt_results[("creation_receipt", tx_hash)])
        if error is not None or not isinstance(receipt, dict):
            decoded["identifier_error"] = error or "invalid transaction receipt"
            continue
        receipt_logs = receipt.get("logs")
        if not isinstance(receipt_logs, list):
            decoded["identifier_error"] = "transaction receipt has no log list"
            continue
        target_index = int(decoded["creation_log_index"])
        possible_emitters: set[str] = set()
        for log in receipt_logs:
            try:
                log_index = parse_rpc_int(log["logIndex"])
                topics = [str(topic).lower() for topic in log.get("topics", [])]
                data = str(log.get("data", "0x")).removeprefix("0x") or "0"
                emitter = str(log["address"]).lower()
            except (KeyError, TypeError, ValueError):
                continue
            if (
                log_index < target_index
                and len(topics) >= 2
                and topics[0] == TRANSFER_TOPIC
                and topics[1] == zero_topic
                and int(data, 16) == 0
                and len(emitter) == 42
            ):
                possible_emitters.add(emitter)
        if not possible_emitters:
            decoded["identifier_error"] = (
                "no preceding zero-mint Transfer emitter in creation receipt"
            )
            continue
        emitters_by_id[creation_id] = sorted(possible_emitters)
        block = int(candidates_by_id[creation_id]["block_number"])
        for emitter in possible_emitters:
            for coin_index in (0, 1):
                key = ("stableng_coin", emitter, block, coin_index)
                coin_calls[key] = {
                    "key": key,
                    "method": "eth_call",
                    "params": [
                        {
                            "to": emitter,
                            "data": COINS_SELECTOR + f"{coin_index:064x}",
                        },
                        hex(block),
                    ],
                }
    if not coin_calls:
        return
    coin_results = run_rpc_calls(
        rpc_url,
        list(coin_calls.values()),
        batch_size,
        workers,
        "Curve receipt-pool validation",
    )

    for creation_id, emitters in emitters_by_id.items():
        row = candidates_by_id[creation_id]
        block = int(row["block_number"])
        expected_pair = pair_key(row["token0"], row["token1"])
        matches: list[tuple[str, list[str]]] = []
        for emitter in emitters:
            values: list[str] = []
            for coin_index in (0, 1):
                value, error = rpc_result(
                    coin_results[("stableng_coin", emitter, block, coin_index)]
                )
                if error is not None:
                    break
                try:
                    values.append(rpc_address(value))
                except ValueError:
                    break
            if len(values) == 2 and pair_key(*values) == expected_pair:
                matches.append((emitter, values))
        decoded = decoded_by_id[creation_id]
        if len(matches) != 1:
            decoded["identifier_error"] = (
                f"expected one receipt emitter with matching coins, found {len(matches)}"
            )
            continue
        pool, coins = matches[0]
        decoded["candidate_pool"] = pool
        decoded["event_token0"], decoded["event_token1"] = coins
        decoded["candidate_identity_kind"] = "pool_address"
        decoded["identifier_recovery_method"] = (
            "receipt_zero_mint_emitter_with_coins_validation"
        )
        decoded["identifier_error"] = None


def validate_recovered_identifiers(result: pl.DataFrame) -> None:
    """Validate identifier shape and decoded-pair agreement before returning."""
    for row in result.iter_rows(named=True):
        pool = row["candidate_pool"]
        if pool is None:
            if not row["identifier_error"]:
                raise ValueError(
                    f"creation row {row['creation_row_id']} is unresolved without an error"
                )
            continue
        kind = row["candidate_identity_kind"]
        expected_length = 66 if kind == "pool_id" else 42
        if (
            len(pool) != expected_length
            or not pool.startswith("0x")
            or any(char not in "0123456789abcdef" for char in pool[2:])
        ):
            raise ValueError(
                f"creation row {row['creation_row_id']} has a malformed identity"
            )
        pool_id = row["candidate_pool_id"]
        if pool_id is not None and (
            len(pool_id) != 66
            or not pool_id.startswith("0x")
            or any(char not in "0123456789abcdef" for char in pool_id[2:])
        ):
            raise ValueError(
                f"creation row {row['creation_row_id']} has a malformed pool ID"
            )
        event_pair = pair_key(row["event_token0"], row["event_token1"])
        expected_pair = pair_key(row["token0"], row["token1"])
        if event_pair is not None and event_pair != expected_pair:
            raise ValueError(
                f"creation row {row['creation_row_id']} has an event token pair "
                "that differs from its catalog token pair"
            )


def recover_pool_identifiers(
    rpc_url: str,
    candidates: pl.DataFrame,
    batch_size: int,
    workers: int,
) -> pl.DataFrame:
    validate_creation_candidates(candidates)
    calls, grouped = make_creation_log_calls(candidates)
    results = run_rpc_calls(
        rpc_url,
        calls,
        batch_size,
        workers,
        "Creation logs",
    )

    decoded_by_id: dict[int, dict[str, Any]] = {}
    ambiguous_balancer_options: dict[int, list[dict[str, Any]]] = {}
    candidates_by_id = {
        int(row["creation_row_id"]): row
        for row in candidates.iter_rows(named=True)
    }
    for key, creation_ids in grouped.items():
        _, pool_type, _, tx_index, token0, token1 = key
        value, error = rpc_result(results[key])
        if error is not None or not isinstance(value, list):
            for creation_id in creation_ids:
                decoded_by_id[creation_id] = empty_identifier(
                    error or "invalid eth_getLogs result"
                )
            continue
        transaction_logs = sorted(
            (
                log
                for log in value
                if parse_rpc_int(log.get("transactionIndex")) == tx_index
            ),
            key=lambda log: parse_rpc_int(log["logIndex"]),
        )
        logs: list[dict[str, Any]] = []
        decode_errors: list[str] = []
        expected_pair = pair_key(token0, token1)
        for log in transaction_logs:
            try:
                decoded = decode_creation_log(pool_type, log)
            except (KeyError, TypeError, ValueError) as exc:
                decode_errors.append(str(exc))
                continue
            event_pair = pair_key(decoded["event_token0"], decoded["event_token1"])
            if event_pair is None or event_pair == expected_pair:
                logs.append(decoded)
        if pool_type == BALANCER_V2_TYPE and len(logs) != len(creation_ids):
            for creation_id in creation_ids:
                ambiguous_balancer_options[creation_id] = logs
            continue
        if len(logs) != len(creation_ids):
            message = (
                f"expected {len(creation_ids)} matching creation log(s), "
                f"found {len(logs)}"
            )
            if decode_errors:
                message += "; decode errors: " + " | ".join(decode_errors[:3])
            for creation_id in creation_ids:
                decoded_by_id[creation_id] = empty_identifier(message)
            continue
        for creation_id, decoded in zip(sorted(creation_ids), logs, strict=True):
            decoded["identifier_error"] = None
            decoded_by_id[creation_id] = decoded

    recover_ambiguous_balancer_v2_logs(
        rpc_url,
        candidates_by_id,
        decoded_by_id,
        ambiguous_balancer_options,
        batch_size,
        workers,
    )
    validate_balancer_v2_pool_tokens(
        rpc_url,
        candidates_by_id,
        decoded_by_id,
        batch_size,
        workers,
    )
    recover_curve_crypto_minters(
        rpc_url,
        candidates_by_id,
        decoded_by_id,
        batch_size,
        workers,
    )
    recover_stableng_receipt_emitters(
        rpc_url,
        candidates_by_id,
        decoded_by_id,
        batch_size,
        workers,
    )

    rows = []
    for row in candidates.iter_rows(named=True):
        creation_id = int(row["creation_row_id"])
        decoded = decoded_by_id.get(
            creation_id,
            empty_identifier("creation event has no pool identity decoder"),
        )
        rows.append({**row, **decoded})
    result = pl.DataFrame(rows, infer_schema_length=None)
    validate_recovered_identifiers(result)
    return result


def state_key_for_row(row: dict[str, Any]) -> tuple[Any, ...]:
    return (
        "state",
        row["pool_type"],
        row["candidate_pool"],
        row.get("candidate_pool_id"),
        row["candidate_emitter"],
        state_adapter_for_row(row),
        int(row["snapshot_block"]),
    )


def v1_erc20_token(row: dict[str, Any]) -> str:
    for column in ("event_token0", "event_token1", "token0", "token1"):
        token = row.get(column)
        if token is not None and token.lower() not in {ZERO_ADDRESS, WETH}:
            return token.lower()
    raise ValueError("V1 exchange has no non-native token")


def state_adapter_for_row(row: dict[str, Any]) -> str:
    """Return the historical-state interface selected for a creation row."""

    pool_type = row["pool_type"]
    emitter = str(row.get("candidate_emitter") or "").lower()
    if pool_type == V2_TYPE:
        if emitter in SPURIOUS_V2_EMITTERS:
            return "excluded_non_pool_paircreated_collision"
        if emitter in BUTTONSWAP_FACTORIES:
            return "buttonswap_liquidity_balances"
        if emitter in NONSTANDARD_V2_CUSTODY_FACTORIES:
            return "v2_nonstandard_custody_balances"
        if emitter in ZKSWAP_FACTORIES:
            return "zkswap_pool_custody_balances"
        return "v2_get_reserves"
    if pool_type == V3_TYPE:
        if emitter in KYBER_ELASTIC_FACTORIES:
            return "kyber_elastic_get_liquidity_state"
        return "v3_current_liquidity"
    return {
        V1_TYPE: "v1_exchange_custody_balances",
        V4_TYPE: "uniswap_v4_stateview_liquidity",
        BALANCER_V2_TYPE: "balancer_v2_vault_pool_tokens",
        BALANCER_V3_TYPE: "balancer_v3_current_live_balances",
        CURVE_CRYPTO_TYPE: "curve_internal_balances",
        CURVE_FACTORY_TYPE: "curve_internal_balances",
        CURVE_META_TYPE: "curve_internal_balances",
        CURVE_STABLENG_TYPE: "curve_internal_balances",
        CURVE_TWOCRYPTO_TYPE: "curve_internal_balances",
        BANCOR_V3_TYPE: "bancor_v3_network_info_trading_liquidity",
        DODO_DVM_TYPE: "dodo_vault_reserves",
        DODO_DPP_TYPE: "dodo_vault_reserves",
        DODO_DSP_TYPE: "dodo_vault_reserves",
        DODO_GSP_TYPE: "dodo_vault_reserves",
        KYBER_DMM_TYPE: "kyber_dmm_reserves",
        KYBER_STATIC_TYPE: "kyber_static_reserves",
        MAVERICK_V1_TYPE: "maverick_v1_bin_balances",
        MAVERICK_V2_TYPE: "maverick_v2_pool_state_reserves",
    }.get(pool_type, "unsupported")


def make_state_calls(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Build deduplicated protocol-specific historical state calls.

    A state can require more than one RPC call.  The final element of each call
    key names that component; ``query_states`` folds the components back into
    the state key consumed by downstream analyzers.
    """

    calls: dict[tuple[Any, ...], dict[str, Any]] = {}

    def schedule(
        state_key: tuple[Any, ...],
        component: str,
        method: str,
        params: list[Any],
    ) -> None:
        call_key = (*state_key, component)
        calls[call_key] = {
            "key": call_key,
            "method": method,
            "params": params,
        }

    def eth_call(
        state_key: tuple[Any, ...],
        component: str,
        to: str,
        data: str,
        block: int,
    ) -> None:
        schedule(
            state_key,
            component,
            "eth_call",
            [{"to": to, "data": data}, hex(block)],
        )

    for row in rows:
        pool_type = row["pool_type"]
        pool = row["candidate_pool"]
        emitter = row["candidate_emitter"]
        snapshot_block = int(row["snapshot_block"])
        if pool is None or pool_type not in SUPPORTED_TYPES:
            continue

        key = state_key_for_row(row)
        adapter = state_adapter_for_row(row)
        if adapter == "excluded_non_pool_paircreated_collision":
            # These emitters use the PairCreated topic for ordinary ERC-20
            # deployments.  Their decoded `pair` contracts fail token0(),
            # token1(), factory(), and getReserves() validation at creation.
            continue
        if adapter == "buttonswap_liquidity_balances":
            eth_call(
                key,
                "main",
                pool,
                BUTTONSWAP_LIQUIDITY_BALANCES_SELECTOR,
                snapshot_block,
            )
        elif adapter in {
            "zkswap_pool_custody_balances",
            "v2_nonstandard_custody_balances",
        }:
            for component, token in (
                ("reserve0", row.get("event_token0") or row.get("token0")),
                ("reserve1", row.get("event_token1") or row.get("token1")),
            ):
                token = str(token).lower()
                if token == ZERO_ADDRESS:
                    schedule(
                        key,
                        component,
                        "eth_getBalance",
                        [pool, hex(snapshot_block)],
                    )
                else:
                    eth_call(
                        key,
                        component,
                        token,
                        ERC20_BALANCE_OF_SELECTOR + abi_address_argument(pool),
                        snapshot_block,
                    )
        elif adapter == "kyber_elastic_get_liquidity_state":
            eth_call(
                key,
                "main",
                pool,
                KYBER_ELASTIC_LIQUIDITY_STATE_SELECTOR,
                snapshot_block,
            )
        elif adapter == "bancor_v3_network_info_trading_liquidity":
            argument = abi_address_argument(pool)
            eth_call(
                key,
                "liquidity",
                BANCOR_NETWORK_INFO,
                BANCOR_TRADING_LIQUIDITY_SELECTOR + argument,
                snapshot_block,
            )
            eth_call(
                key,
                "enabled",
                BANCOR_NETWORK_INFO,
                BANCOR_TRADING_ENABLED_SELECTOR + argument,
                snapshot_block,
            )
        elif pool_type == V1_TYPE:
            token = v1_erc20_token(row)
            schedule(
                key,
                "native",
                "eth_getBalance",
                [pool, hex(snapshot_block)],
            )
            eth_call(
                key,
                "token",
                token,
                ERC20_BALANCE_OF_SELECTOR + abi_address_argument(pool),
                snapshot_block,
            )
        elif pool_type == V2_TYPE:
            eth_call(key, "main", pool, GET_RESERVES_SELECTOR, snapshot_block)
        elif pool_type == V3_TYPE:
            eth_call(key, "main", pool, LIQUIDITY_SELECTOR, snapshot_block)
        elif pool_type == V4_TYPE:
            if emitter != V4_POOL_MANAGER:
                continue
            eth_call(
                key,
                "main",
                V4_STATE_VIEW,
                V4_GET_LIQUIDITY_SELECTOR + pool.removeprefix("0x"),
                snapshot_block,
            )
        elif pool_type == BALANCER_V2_TYPE:
            pool_id = row.get("candidate_pool_id")
            if emitter is None or pool_id is None:
                continue
            eth_call(
                key,
                "main",
                emitter,
                GET_POOL_TOKENS_SELECTOR + pool_id.removeprefix("0x"),
                snapshot_block,
            )
        elif pool_type == BALANCER_V3_TYPE:
            if emitter is None:
                continue
            eth_call(
                key,
                "main",
                emitter,
                BALANCER_V3_LIVE_BALANCES_SELECTOR
                + abi_address_argument(pool),
                snapshot_block,
            )
        elif pool_type in {
            CURVE_CRYPTO_TYPE,
            CURVE_FACTORY_TYPE,
            CURVE_META_TYPE,
            CURVE_STABLENG_TYPE,
            CURVE_TWOCRYPTO_TYPE,
        }:
            eth_call(
                key,
                "reserve0",
                pool,
                BALANCES_SELECTOR + abi_uint_argument(0),
                snapshot_block,
            )
            eth_call(
                key,
                "reserve1",
                pool,
                BALANCES_SELECTOR + abi_uint_argument(1),
                snapshot_block,
            )
        elif pool_type in {
            DODO_DVM_TYPE,
            DODO_DPP_TYPE,
            DODO_DSP_TYPE,
            DODO_GSP_TYPE,
        }:
            eth_call(
                key,
                "main",
                pool,
                DODO_GET_VAULT_RESERVE_SELECTOR,
                snapshot_block,
            )
        elif pool_type in {KYBER_DMM_TYPE, KYBER_STATIC_TYPE}:
            eth_call(key, "main", pool, GET_RESERVES_SELECTOR, snapshot_block)
        elif pool_type == MAVERICK_V1_TYPE:
            eth_call(
                key,
                "reserve0",
                pool,
                MAVERICK_V1_BALANCE_A_SELECTOR,
                snapshot_block,
            )
            eth_call(
                key,
                "reserve1",
                pool,
                MAVERICK_V1_BALANCE_B_SELECTOR,
                snapshot_block,
            )
        else:  # MAVERICK_V2_TYPE
            eth_call(
                key,
                "main",
                pool,
                MAVERICK_GET_STATE_SELECTOR,
                snapshot_block,
            )
    return list(calls.values())


def decode_state(
    pool_type: str,
    value: Any,
) -> tuple[int | None, int | None, int | None, bool]:
    if not isinstance(value, str) or value in {"", "0x"}:
        raise ValueError("empty state result")
    data = value.removeprefix("0x")
    if pool_type == V2_TYPE:
        if len(data) < 128:
            raise ValueError("getReserves result is too short")
        reserve0 = int(data[:64], 16)
        reserve1 = int(data[64:128], 16)
        return reserve0, reserve1, None, reserve0 > 0 and reserve1 > 0
    if len(data) < 64:
        raise ValueError("liquidity result is too short")
    liquidity = int(data[:64], 16)
    return None, None, liquidity, liquidity > 0


def rpc_hex_data(value: Any, label: str) -> str:
    if not isinstance(value, str) or value in {"", "0x"}:
        raise ValueError(f"empty {label} result")
    data = value.removeprefix("0x")
    if not data or any(char not in "0123456789abcdefABCDEF" for char in data):
        raise ValueError(f"invalid hex in {label} result")
    return data


def decode_uint_call(value: Any, label: str) -> int:
    data = rpc_hex_data(value, label)
    return int(data, 16)


def decode_two_word_call(value: Any, label: str) -> tuple[int, int]:
    data = rpc_hex_data(value, label)
    if len(data) < 128:
        raise ValueError(f"{label} result is too short")
    return int(data[:64], 16), int(data[64:128], 16)


def decode_three_word_call(value: Any, label: str) -> tuple[int, int, int]:
    data = rpc_hex_data(value, label)
    if len(data) < 192:
        raise ValueError(f"{label} result is too short")
    return (
        int(data[:64], 16),
        int(data[64:128], 16),
        int(data[128:192], 16),
    )


def pair_values_in_row_order(
    row: dict[str, Any], value0: int, value1: int
) -> tuple[int, int]:
    """Map protocol/event token order to the creation-table token order."""

    event0 = normalize_token(row.get("event_token0"))
    event1 = normalize_token(row.get("event_token1"))
    target0 = normalize_token(row.get("token0"))
    target1 = normalize_token(row.get("token1"))
    if None in {event0, event1, target0, target1}:
        return value0, value1
    if (event0, event1) == (target0, target1):
        return value0, value1
    if (event0, event1) == (target1, target0):
        return value1, value0
    raise ValueError("state token order does not match candidate pair")


def decode_state_components(
    row: dict[str, Any], components: dict[str, Any]
) -> tuple[int | None, int | None, int | None, bool]:
    """Decode one logical state from its successful RPC components."""

    pool_type = row["pool_type"]
    adapter = state_adapter_for_row(row)
    if adapter == "buttonswap_liquidity_balances":
        data = rpc_hex_data(
            components["main"], "Buttonswap liquidity balances"
        )
        if len(data) < 320:
            raise ValueError(
                "Buttonswap liquidity balances result is too short"
            )
        # liquidityBalances() returns five words.  The token0 custody balance
        # is split between its first and third values; token1 is the second.
        value0 = int(data[:64], 16) + int(data[128:192], 16)
        value1 = int(data[64:128], 16)
        reserve0, reserve1 = pair_values_in_row_order(row, value0, value1)
        return reserve0, reserve1, None, reserve0 > 0 and reserve1 > 0
    if adapter in {
        "zkswap_pool_custody_balances",
        "v2_nonstandard_custody_balances",
    }:
        value0 = decode_uint_call(components["reserve0"], "reserve0")
        value1 = decode_uint_call(components["reserve1"], "reserve1")
        reserve0, reserve1 = pair_values_in_row_order(row, value0, value1)
        return reserve0, reserve1, None, reserve0 > 0 and reserve1 > 0
    if adapter == "kyber_elastic_get_liquidity_state":
        base_liquidity, reinvest_liquidity, _ = decode_three_word_call(
            components["main"], "Kyber Elastic liquidity state"
        )
        liquidity = base_liquidity + reinvest_liquidity
        return None, None, liquidity, liquidity > 0
    if adapter == "bancor_v3_network_info_trading_liquidity":
        bnt_liquidity, base_liquidity = decode_two_word_call(
            components["liquidity"], "Bancor trading liquidity"
        )
        enabled = decode_uint_call(components["enabled"], "Bancor trading enabled")
        if enabled not in {0, 1}:
            raise ValueError("Bancor tradingEnabled result is not ABI bool")
        reserve0, reserve1 = pair_values_in_row_order(
            row, base_liquidity, bnt_liquidity
        )
        active = enabled == 1 and reserve0 > 0 and reserve1 > 0
        return reserve0, reserve1, None, active
    if pool_type in {V2_TYPE, V3_TYPE, V4_TYPE}:
        return decode_state(pool_type, components["main"])

    if pool_type == V1_TYPE:
        native = decode_uint_call(components["native"], "ETH balance")
        token = decode_uint_call(components["token"], "token balance")
        event0 = normalize_token(row.get("event_token0"))
        if event0 == WETH:
            reserve0, reserve1 = native, token
        else:
            reserve0, reserve1 = token, native
        reserve0, reserve1 = pair_values_in_row_order(
            row, reserve0, reserve1
        )
    elif pool_type == BALANCER_V2_TYPE:
        data = rpc_hex_data(components["main"], "Balancer getPoolTokens")
        tokens = dynamic_address_array(data, 0)
        balances = dynamic_uint_array(data, 1)
        if len(tokens) != len(balances):
            raise ValueError("Balancer token/balance array lengths differ")
        by_token = dict(zip(tokens, balances))
        token0 = normalize_token(row.get("token0"))
        token1 = normalize_token(row.get("token1"))
        if token0 not in by_token or token1 not in by_token:
            raise ValueError("Balancer balances do not contain candidate pair")
        reserve0, reserve1 = by_token[token0], by_token[token1]
    elif pool_type == BALANCER_V3_TYPE:
        data = rpc_hex_data(
            components["main"], "Balancer getCurrentLiveBalances"
        )
        balances = dynamic_uint_array(data, 0)
        if len(balances) != 2:
            raise ValueError(
                "Balancer two-token pool did not return two live balances"
            )
        reserve0, reserve1 = pair_values_in_row_order(
            row, balances[0], balances[1]
        )
    elif pool_type in {
        CURVE_CRYPTO_TYPE,
        CURVE_FACTORY_TYPE,
        CURVE_META_TYPE,
        CURVE_STABLENG_TYPE,
        CURVE_TWOCRYPTO_TYPE,
        MAVERICK_V1_TYPE,
    }:
        # Some Curve forwarding proxies append large return buffers;
        # ABI uint256 is the first word, not the integer represented by the
        # entire response.
        data0 = rpc_hex_data(components["reserve0"], "reserve0")
        data1 = rpc_hex_data(components["reserve1"], "reserve1")
        if len(data0) < 64 or len(data1) < 64:
            raise ValueError("Curve reserve result is too short")
        value0 = int(data0[:64], 16)
        value1 = int(data1[:64], 16)
        reserve0, reserve1 = pair_values_in_row_order(row, value0, value1)
    else:  # DODO, Kyber DMM and static, Maverick V2
        value0, value1 = decode_two_word_call(components["main"], "state")
        reserve0, reserve1 = pair_values_in_row_order(row, value0, value1)

    active = reserve0 > 0 and reserve1 > 0
    return reserve0, reserve1, None, active


def query_states(
    rpc_url: str,
    rows: list[dict[str, Any]],
    batch_size: int,
    workers: int,
) -> dict[tuple[Any, ...], dict[str, Any]]:
    calls = make_state_calls(rows)
    results = run_rpc_calls(
        rpc_url,
        calls,
        batch_size,
        workers,
        "Historical liquidity",
    )
    contexts = {state_key_for_row(row): row for row in rows}
    component_results: dict[
        tuple[Any, ...], dict[str, tuple[Any | None, str | None]]
    ] = defaultdict(dict)
    for call in calls:
        call_key = call["key"]
        state_key = call_key[:-1]
        component = call_key[-1]
        component_results[state_key][component] = rpc_result(results[call_key])

    decoded: dict[tuple[Any, ...], dict[str, Any]] = {}
    for key, row in contexts.items():
        adapter = state_adapter_for_row(row)
        if adapter == "excluded_non_pool_paircreated_collision":
            decoded[key] = {
                "reserve0_raw": None,
                "reserve1_raw": None,
                "active_liquidity_raw": None,
                "is_active": None,
                "pool_is_valid": False,
                "state_method": adapter,
                "liquidity_error": (
                    "verified non-pool PairCreated signature collision"
                ),
            }
    for key, results_by_component in component_results.items():
        adapter = state_adapter_for_row(contexts[key])
        errors = [
            error
            for _, error in results_by_component.values()
            if error is not None
        ]
        if errors:
            error = errors[0] if len(errors) == 1 else "; ".join(errors)
            decoded[key] = {
                "reserve0_raw": None,
                "reserve1_raw": None,
                "active_liquidity_raw": None,
                "is_active": None,
                "pool_is_valid": None,
                "state_method": adapter,
                "liquidity_error": error,
            }
            continue
        try:
            values = {
                component: value
                for component, (value, _) in results_by_component.items()
            }
            reserve0, reserve1, liquidity, active = decode_state_components(
                contexts[key], values
            )
            decoded[key] = {
                "reserve0_raw": reserve0,
                "reserve1_raw": reserve1,
                "active_liquidity_raw": liquidity,
                "is_active": active,
                "pool_is_valid": True,
                "state_method": adapter,
                "liquidity_error": None,
            }
        except (TypeError, ValueError) as exc:
            decoded[key] = {
                "reserve0_raw": None,
                "reserve1_raw": None,
                "active_liquidity_raw": None,
                "is_active": None,
                "pool_is_valid": None,
                "state_method": adapter,
                "liquidity_error": str(exc),
            }
    return decoded

