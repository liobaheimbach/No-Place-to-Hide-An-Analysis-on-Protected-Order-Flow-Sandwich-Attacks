#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import csv
import os

from concurrent.futures import ThreadPoolExecutor

import numpy as np
import matplotlib
import matplotlib.pyplot as plt

# Paper plot style: serif 6.3pt to match the body text, and the project
# palette.
matplotlib.rc('font', family='serif', size=6.3)

# Qualitative palette for cluster identity. Same categorical colors as the
# rest of the paper's figures.
CLUSTER_COLORS = ['#05668D', '#02C39A', '#F8BE57', '#DA3E52',
                  '#6A4C93', '#8B5E3C', '#1B998B', '#C05299']

from itertools import combinations
from web3 import Web3
from pyevmasm import disassemble_all
from evmole import contract_info

from sklearn.cluster import DBSCAN
from sklearn.manifold import MDS


###########################################################################
# Configuration
###########################################################################

CSV_FILE = (
    os.environ.get("CLUSTER_CSV",
                   "./exports/ethereum_population_sandwiches.csv")
)

RPC_URL = (
    os.environ.get("EVM_RPC_ETHEREUM",
                   "http://127.0.0.1:8545")
)

CODE_NGRAM = 3

# A DBSCAN distance of 0.25 implements the study's 75% similarity
# threshold in both clustering stages.
EPS = 0.25

# Output PDF, relative to the current working directory (plot/ is created).
OUTPUT_PDF = "plot/eth_bot_smart_contract_clustering.pdf"


###########################################################################
# Web3
###########################################################################

w3 = Web3(
    Web3.HTTPProvider(RPC_URL)
)


###########################################################################
# ERC-1967 constants
###########################################################################

# ERC-1967 implementation storage slot
IMPLEMENTATION_SLOT = (
    "0x360894a13ba1a3210667c828492db98dca3e2076cc3735a920a3ca505d382bbc"
)

# ERC-1967 Upgraded(address) event
#
# event Upgraded(address indexed implementation);
#
# keccak256("Upgraded(address)")
UPGRADED_TOPIC = (
    "0xbc7cd75a20ee27fd9adebab32041f755214dbc6bffa90cc0225b39da2e5c2d3b"
)

ZERO_ADDRESS = (
    "0x0000000000000000000000000000000000000000"
)


###########################################################################
# Chunked log retrieval
#
# A single fromBlock=0/toBlock=latest query is rejected by nodes that cap
# the scanned range (e.g. 'query exceeds max block range 100000').
# Try the whole range first, since an archive node that allows it needs one
# request, and fall back to fixed windows only when the node refuses.
###########################################################################

LOG_WINDOW = 100_000
LOG_CONCURRENCY = 16


def get_logs_chunked(address, topic, window=LOG_WINDOW):
    """
    All logs for one address/topic, windowed when the node caps the range.
    """
    try:
        return w3.eth.get_logs({
            "address": address,
            "topics": [topic],
            "fromBlock": 0,
            "toBlock": "latest",
        })
    except Exception:
        pass

    latest = w3.eth.block_number

    ranges = [
        (start, min(start + window - 1, latest))
        for start in range(0, latest + 1, window)
    ]

    def fetch(span):

        start, end = span

        return w3.eth.get_logs({
            "address": address,
            "topics": [topic],
            "fromBlock": start,
            "toBlock": end,
        })

    # A capped range takes one request per LOG_WINDOW blocks of the chain
    # for each proxy. These are independent reads, so fan them out.
    logs = []

    with ThreadPoolExecutor(max_workers=LOG_CONCURRENCY) as pool:

        for chunk in pool.map(fetch, ranges):
            logs.extend(chunk)

    return logs


###########################################################################
# Similarity functions
###########################################################################

def jaccard_similarity(s1, s2):
    """
    Jaccard similarity between two sets.
    """

    if not s1 and not s2:
        return 1.0

    if not s1 or not s2:
        return 0.0

    return len(s1 & s2) / len(s1 | s2)


def overlap_similarity(s1, s2):
    """
    Overlap coefficient.

    1.0 -> smaller set is completely contained
           in the larger set

    0.0 -> no overlap
    """

    if not s1 and not s2:
        return 1.0

    if not s1 or not s2:
        return 0.0

    return len(s1 & s2) / min(
        len(s1),
        len(s2)
    )


###########################################################################
# Bytecode processing
###########################################################################

def strip_metadata(bytecode_hex: str):
    """
    Remove Solidity CBOR metadata.
    """

    if bytecode_hex.startswith("0x"):
        bytecode_hex = bytecode_hex[2:]

    bytecode = bytes.fromhex(
        bytecode_hex
    )

    if len(bytecode) < 2:
        return bytecode_hex

    metadata_length = int.from_bytes(
        bytecode[-2:],
        "big"
    )

    if metadata_length + 2 <= len(bytecode):

        bytecode = bytecode[
            :-(metadata_length + 2)
        ]

    return bytecode.hex()


def opcode_sequence(bytecode_hex: str):
    """
    Return opcode names only.

    PUSH operands are ignored.
    """

    bytecode = bytes.fromhex(
        strip_metadata(bytecode_hex)
    )

    return [
        instr.name
        for instr in disassemble_all(bytecode)
    ]


def ngrams(opcodes, n=3):
    """
    Return a set of opcode n-grams.
    """

    return {
        tuple(opcodes[i:i+n])
        for i in range(len(opcodes) - n + 1)
    }


def contract_similarity(
    bytecode1,
    bytecode2,
    n=3
):
    """
    Code similarity using Jaccard similarity
    over opcode n-grams.
    """

    ops1 = opcode_sequence(
        bytecode1
    )

    ops2 = opcode_sequence(
        bytecode2
    )

    grams1 = ngrams(
        ops1,
        n
    )

    grams2 = ngrams(
        ops2,
        n
    )

    return jaccard_similarity(
        grams1,
        grams2
    )


###########################################################################
# Initial proxy groups
###########################################################################

# Maps contract address -> initial group ID
initial_groups = {}

# Maps initial group ID -> set of addresses
initial_group_members = {}

next_group_id = 0


def create_initial_group(members):
    """
    Create an initial group containing the supplied addresses.

    All contracts originating from the same proxy are placed in the
    same initial group.
    """

    global next_group_id

    group_id = next_group_id

    next_group_id += 1

    initial_group_members[
        group_id
    ] = set()

    for address in members:

        initial_groups[
            address
        ] = group_id

        initial_group_members[
            group_id
        ].add(address)

    return group_id


###########################################################################
# Read bot addresses
###########################################################################

bots = {}

with open(
    CSV_FILE,
    "r",
    newline="",
    encoding="utf-8"
) as f:

    reader = csv.DictReader(f)

    for row in reader:

        bot = row["entity_id"]

        if bot not in bots:
            bots[bot] = 0

        bots[bot] += 1


print(
    f"Found {len(bots)} unique bot entries."
)


###########################################################################
# Retrieve contract bytecode
#
# For EIP-1967 proxies, a proxy and the implementations named in its
# Upgraded events that have bytecode form one initial group.
###########################################################################

bytecodes = {}

group_id_to_proxy_address = {}

for bot in bots:

    for bot_address in bot.split(":"):

        if not bot_address.startswith("0x"):
            continue

        try:

            address = Web3.to_checksum_address(
                bot_address
            )

            ################################################################
            # Retrieve proxy bytecode
            ################################################################

            bytecode = w3.eth.get_code(
                address
            )

            if len(bytecode) == 0:
                continue

            ################################################################
            # Check ERC-1967 implementation slot
            ################################################################

            raw = w3.eth.get_storage_at(
                address,
                IMPLEMENTATION_SLOT
            )

            current_implementation = (
                Web3.to_checksum_address(
                    "0x" + raw.hex()[-40:]
                )
            )

            ################################################################
            # EIP-1967 proxy
            ################################################################

            if current_implementation != ZERO_ADDRESS:

                print(
                    "\nFound an EIP-1967 Proxy contract:",
                    address
                )

                print(
                    "Scanning for emitted "
                    "'Upgraded' events..."
                )

                ################################################################
                # Retrieve all Upgraded events
                ################################################################

                logs = get_logs_chunked(
                    address,
                    UPGRADED_TOPIC
                )

                print(
                    "Found",
                    len(logs),
                    "upgrades..."
                )

                proxy_members = set()

                ################################################################
                # Retrieve the implementations named in Upgraded events
                ################################################################

                for log in logs:

                    implementation = (
                        Web3.to_checksum_address(
                            "0x"
                            + log["topics"][1].hex()[-40:]
                        )
                    )

                    print(
                        f"Block: {log['blockNumber']}, "
                        f"TX: "
                        f"{log['transactionHash'].hex()}, "
                        f"Implementation: "
                        f"{implementation}"
                    )

                    proxy_members.add(
                        implementation
                    )

                ################################################################
                # Retrieve bytecode for all implementations
                ################################################################

                valid_proxy_members = {
                    address
                }

                for implementation in proxy_members:

                    try:

                        implementation_code = (
                            w3.eth.get_code(
                                implementation
                            )
                        )

                        if len(
                            implementation_code
                        ) == 0:

                            print(
                                "    No bytecode for:",
                                implementation
                            )

                            continue

                        bytecodes[
                            implementation
                        ] = implementation_code.hex()

                        valid_proxy_members.add(
                            implementation
                        )

                    except Exception as e:

                        print(
                            f"Could not retrieve "
                            f"implementation bytecode "
                            f"for {implementation}: {e}"
                        )

                ################################################################
                # Create initial proxy group
                ################################################################

                group_id = create_initial_group(
                    valid_proxy_members
                )

                group_id_to_proxy_address[group_id] = address

                print(
                    f"\nInitial proxy group "
                    f"{group_id}:"
                )

                for member in sorted(
                    valid_proxy_members
                ):

                    print(
                        "   ",
                        member
                    )

            ################################################################
            # Normal non-proxy contract
            ################################################################

            else:

                bytecodes[
                    address
                ] = bytecode.hex()

                group_id = create_initial_group(
                    {address}
                )

                print(
                    f"\nNormal contract {address} "
                    f"assigned to initial group "
                    f"{group_id}"
                )

        except Exception as e:

            print(
                f"Could not retrieve bytecode "
                f"for {bot_address}: {e}"
            )


print(
    f"\nFound {len(bytecodes)} contracts with bytecode."
)

print(
    f"Found {len(initial_group_members)} "
    f"initial groups."
)


###########################################################################
# Print initial groups
###########################################################################

print(
    "\n"
    "=================================================="
)

print(
    "INITIAL GROUPS"
)

print(
    "=================================================="
)

for group_id in sorted(
    initial_group_members
):

    members = initial_group_members[
        group_id
    ]

    print(
        f"\nInitial Group {group_id} "
        f"({len(members)} contracts)"
    )

    for address in sorted(
        members
    ):

        print(
            "   ",
            address
        )


###########################################################################
# Extract ALL function selectors
#
# No distinction between known and unknown selectors.
###########################################################################

selectors = {}


for address, bytecode in bytecodes.items():

    print(
        f"Extracting selectors: {address}"
    )

    try:

        info = contract_info(
            bytecode,
            selectors=True,
            arguments=True,
            state_mutability=True,
        )

    except Exception as e:

        print(
            f"Could not extract selectors "
            f"for {address}: {e}"
        )

        continue

    selectors[
        address
    ] = {
        "0x" + function.selector
        for function in info.functions
    }

    print(
        f"    {len(selectors[address])} selectors"
    )


###########################################################################
# Keep contracts for which selector extraction succeeded
###########################################################################

addresses = [
    address
    for address in bytecodes
    if address in selectors
]


print(
    f"\nUsing {len(addresses)} contracts."
)


###########################################################################
# STEP 1
#
# BYTECODE 3-GRAM SIMILARITY
###########################################################################

print(
    "\n"
    "=================================================="
)

print(
    "STEP 1: BYTECODE 3-GRAM SIMILARITY"
)

print(
    "==================================================\n"
)

print(
    f"Using constant eps = {EPS:.2f}"
)


n = len(addresses)

code_similarity = np.eye(
    n
)


###########################################################################
# Compute bytecode similarity matrix
###########################################################################

for i, j in combinations(
    range(n),
    2
):

    addr1 = addresses[i]
    addr2 = addresses[j]

    sim = contract_similarity(
        bytecodes[addr1],
        bytecodes[addr2],
        n=CODE_NGRAM,
    )

    code_similarity[
        i,
        j
    ] = sim

    code_similarity[
        j,
        i
    ] = sim


###########################################################################
# Bytecode distance
###########################################################################

code_distance = (
    1.0
    -
    code_similarity
)


###########################################################################
# Enforce proxy-origin constraints
#
# All implementations originating from the same proxy are considered
# members of the same initial group.
#
# Therefore, their pairwise distance is forced to zero.
###########################################################################

for i, j in combinations(
    range(n),
    2
):

    addr1 = addresses[i]
    addr2 = addresses[j]

    group1 = initial_groups.get(
        addr1
    )

    group2 = initial_groups.get(
        addr2
    )

    if (
        group1 is not None
        and group1 == group2
    ):

        code_distance[
            i,
            j
        ] = 0.0

        code_distance[
            j,
            i
        ] = 0.0

        code_similarity[
            i,
            j
        ] = 1.0

        code_similarity[
            j,
            i
        ] = 1.0


###########################################################################
# Bytecode DBSCAN
###########################################################################

code_dbscan = DBSCAN(
    metric="precomputed",
    eps=EPS,
    min_samples=1,
)


code_labels = code_dbscan.fit_predict(
    code_distance
)


###########################################################################
# Construct bytecode clusters
###########################################################################

code_clusters = {}


for addr, label in zip(
    addresses,
    code_labels
):

    code_clusters.setdefault(
        label,
        []
    ).append(
        addr
    )


###########################################################################
# Print bytecode clusters
###########################################################################

print(
    "\nBytecode clusters:"
)


for label in sorted(
    code_clusters
):

    members = code_clusters[
        label
    ]

    print(
        f"\nBytecode Cluster {label} "
        f"({len(members)} contracts)"
    )

    for addr in members:

        initial_group = initial_groups.get(
            addr
        )

        print(
            f"    {addr} "
            f"(initial group {initial_group})"
        )


###########################################################################
# STEP 2
#
# FUNCTION SELECTOR SIMILARITY
###########################################################################

print(
    "\n"
    "=================================================="
)

print(
    "STEP 2: FUNCTION SELECTOR SIMILARITY"
)

print(
    "==================================================\n"
)

print(
    f"Using constant eps = {EPS:.2f}"
)


###########################################################################
# Build union of selectors for each bytecode cluster
###########################################################################

cluster_selector_sets = {}


for cluster_id, members in (
    code_clusters.items()
):

    cluster_selector_sets[
        cluster_id
    ] = set()

    for addr in members:

        cluster_selector_sets[
            cluster_id
        ].update(
            selectors[addr]
        )


###########################################################################
# Print selector counts
###########################################################################

print(
    "Selector counts per bytecode cluster:\n"
)


for cluster_id in sorted(
    cluster_selector_sets
):

    print(
        f"Cluster {cluster_id}: "
        f"{len(cluster_selector_sets[cluster_id])} "
        f"unique selectors"
    )


###########################################################################
# Cluster IDs
###########################################################################

cluster_ids = sorted(
    code_clusters.keys()
)

num_clusters = len(
    cluster_ids
)


###########################################################################
# Selector similarity matrix
###########################################################################

cluster_selector_similarity = np.eye(
    num_clusters
)


for i, j in combinations(
    range(num_clusters),
    2
):

    cluster1 = cluster_ids[i]
    cluster2 = cluster_ids[j]

    s1 = cluster_selector_sets[
        cluster1
    ]

    s2 = cluster_selector_sets[
        cluster2
    ]

    sim = overlap_similarity(
        s1,
        s2
    )

    cluster_selector_similarity[
        i,
        j
    ] = sim

    cluster_selector_similarity[
        j,
        i
    ] = sim

    print(
        f"Cluster {cluster1} <-> "
        f"Cluster {cluster2}: "
        f"selector similarity = "
        f"{sim * 100:.2f}%"
    )


###########################################################################
# Selector distance matrix
###########################################################################

cluster_selector_distance = (
    1.0
    -
    cluster_selector_similarity
)


###########################################################################
# Selector DBSCAN
###########################################################################

selector_dbscan = DBSCAN(
    metric="precomputed",
    eps=EPS,
    min_samples=1,
)


merged_labels = selector_dbscan.fit_predict(
    cluster_selector_distance
)


###########################################################################
# Print selector-based merging
###########################################################################

print(
    "\nSelector-based merging:"
)


merged_clusters = {}


for cluster_id, merged_label in zip(
    cluster_ids,
    merged_labels
):

    merged_clusters.setdefault(
        merged_label,
        []
    ).append(
        cluster_id
    )


for merged_label in sorted(
    merged_clusters
):

    original_clusters = (
        merged_clusters[
            merged_label
        ]
    )

    print(
        f"\nFinal Cluster {merged_label}: "
        f"Bytecode clusters "
        f"{original_clusters}"
    )


###########################################################################
# Assign final labels to individual contracts
###########################################################################

final_labels = np.empty(
    len(addresses),
    dtype=int
)


for i, addr in enumerate(
    addresses
):

    original_label = code_labels[
        i
    ]

    cluster_index = cluster_ids.index(
        original_label
    )

    final_labels[
        i
    ] = merged_labels[
        cluster_index
    ]


###########################################################################
# Construct final clusters
###########################################################################

final_clusters = {}


for addr, label in zip(
    addresses,
    final_labels
):

    final_clusters.setdefault(
        label,
        []
    ).append(
        addr
    )


###########################################################################
# Print final clusters
###########################################################################

print(
    "\n"
    "=================================================="
)

print(
    "FINAL CLUSTERS"
)

print(
    "=================================================="
)


for label in sorted(
    final_clusters
):

    members = final_clusters[
        label
    ]

    print(
        f"\nFinal Cluster {label} "
        f"({len(members)} contracts)"
    )

    for addr in members:

        print(
            "   ",
            addr
        )


###########################################################################
# FINAL MDS
#
# MDS is based ONLY on bytecode distance.
#
# Colors represent the final two-stage clusters.
###########################################################################

print(
    "\nComputing MDS..."
)


mds = MDS(
    n_components=2,
    dissimilarity="precomputed",
    normalized_stress="auto",
    init="random",
    random_state=42,
    n_init=20,
    max_iter=3000,
)


coords = mds.fit_transform(
    code_distance
)


###########################################################################
# Plot
#
# Proxy implementations are represented by a SINGLE point.
#
# All implementations belonging to the same EIP-1967 proxy are collapsed
# into one point, whose label is the proxy address.
#
# Normal contracts remain individual points.
###########################################################################

plt.figure(
    figsize=(3.4, 2.1)
)

ax = plt.gca()


###########################################################################
# Construct visual groups
#
# Each visual group is either:
#
#   - a proxy and all of its implementations
#   - a normal individual contract
###########################################################################

visual_groups = {}

for group_id, members in initial_group_members.items():

    # Only keep addresses that survived selector extraction
    valid_members = [
        address
        for address in members
        if address in addresses
    ]

    if not valid_members:
        continue

    visual_groups[group_id] = valid_members


###########################################################################
# Assign each visual group its final clustering label
#
# Since all members of a proxy group are forced into the same initial
# group, they should have the same final cluster label.
###########################################################################

visual_group_labels = {}

for group_id, members in visual_groups.items():

    member_labels = [
        final_labels[
            addresses.index(address)
        ]
        for address in members
    ]

    # All members should have the same final label
    unique_member_labels = set(
        member_labels
    )

    if len(unique_member_labels) != 1:

        print(
            f"WARNING: Initial group {group_id} "
            f"has multiple final labels: "
            f"{unique_member_labels}"
        )

    visual_group_labels[group_id] = (
        member_labels[0]
    )


###########################################################################
# Determine coordinates for each visual group
#
# For a proxy group:
#
#   coordinate = centroid of all proxy/implementation points
#
# For a normal contract:
#
#   coordinate = its individual MDS coordinate
###########################################################################

visual_coordinates = {}

for group_id, members in visual_groups.items():

    indices = [
        addresses.index(address)
        for address in members
    ]

    points = coords[
        indices
    ]

    center = np.mean(
        points,
        axis=0
    )

    visual_coordinates[
        group_id
    ] = center


###########################################################################
# Unique final clusters
###########################################################################

unique_labels = sorted(
    set(
        visual_group_labels.values()
    )
)


# One color per final cluster, so every contract in a cluster is drawn
# identically.
colors = [
    CLUSTER_COLORS[i % len(CLUSTER_COLORS)]
    for i in range(len(unique_labels))
]

label_to_color = {
    label: color
    for label, color in zip(
        unique_labels,
        colors
    )
}


###########################################################################
# Plot one point per visual group
###########################################################################

for group_id, center in visual_coordinates.items():

    final_label = visual_group_labels[
        group_id
    ]

    color = label_to_color[
        final_label
    ]

    plt.scatter(
        center[0],
        center[1],
        color=color,
        s=14,
        edgecolors="white",
        linewidths=0.4,
        zorder=3,
    )


###########################################################################
# Label visual groups
###########################################################################

for group_id, center in visual_coordinates.items():

    members = visual_groups[
        group_id
    ]

    # If the group contains multiple addresses, it represents a proxy
    # and its implementations.
    if len(members) > 1:

        # The proxy itself is the label.
        proxy_address = group_id_to_proxy_address[group_id]

        label = (
            proxy_address[:5].lower()
            + "..."
            + proxy_address[-3:].lower()
        )

    else:

        address = members[0]

        label = (
            address[:5].lower()
            + "..."
            + address[-3:].lower()
        )

    ####################################################################
    # Offset each label away from its nearest neighbour.
    #
    # Several bots sit almost on top of each other in MDS space, and a
    # fixed offset draws their labels over one another. Push the label to
    # the side with more room and, for a very close pair, alternate above
    # and below so the two never share a line.
    ####################################################################

    others = [
        visual_coordinates[other_id]
        for other_id in visual_coordinates
        if other_id != group_id
    ]

    dx, dy = 3.0, 3.0
    ha = "left"

    if others:

        nearest = min(
            others,
            key=lambda o: (o[0] - center[0]) ** 2 + (o[1] - center[1]) ** 2
        )

        # Horizontally: away from the neighbour.
        if nearest[0] > center[0]:
            dx, ha = -3.0, "right"

        # Vertically: only when the neighbour is close enough to collide.
        span = max(
            abs(c[1] - center[1])
            for c in visual_coordinates.values()
        ) or 1.0

        if abs(nearest[1] - center[1]) < 0.12 * span:
            dy = -6.0 if nearest[1] > center[1] else 4.0

    plt.annotate(
        label,
        (
            center[0],
            center[1]
        ),
        xytext=(dx, dy),
        textcoords="offset points",
        ha=ha,
        fontsize=6.3,
        family="monospace",
        color="#333333",
    )


###########################################################################
# Plot formatting
###########################################################################

plt.xlabel(
    "MDS dimension 1"
)

plt.ylabel(
    "MDS dimension 2"
)

plt.grid(
    alpha=0.25,
    linewidth=0.4
)

# Labels extend past their points, so the default margins clip them.
ax.margins(x=0.46, y=0.16)

# Full box around the plot area.
for side in ("top", "right", "left", "bottom"):
    ax.spines[side].set_visible(True)
    ax.spines[side].set_linewidth(0.6)

ax.tick_params(width=0.6, length=2.5, pad=1.5)

# Padding stays minimal: the caption carries the explanation, and the figure
# is placed in a single column.
plt.tight_layout(
    pad=0.15
)


###########################################################################
# Save PDF
###########################################################################

os.makedirs(os.path.dirname(OUTPUT_PDF), exist_ok=True)

plt.savefig(
    OUTPUT_PDF,
    format="pdf",
    bbox_inches="tight",
    pad_inches=0.01,
)

print(
    f"\nPlot saved to: {OUTPUT_PDF}"
)

