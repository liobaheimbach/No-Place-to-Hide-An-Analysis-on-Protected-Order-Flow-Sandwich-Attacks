"""Sandwiches of the attributed bot population, for the fee and block-time fetchers.

The population is every sandwich in --members (bot_entity_sandwiches, or on
Ethereum bot_entity_sandwiches_private, from build_bot_entities.py select),
matched to the sandwich table on (front_tx, back_tx, pool), minus the attacks
listed in the --exclude file, excluded_attacks.parquet of
../realbots/exclude_mutual_attacks.py.
"""

KEY = "front_tx, back_tx, pool"


def add_arguments(parser, members_default):
    parser.add_argument("--members", default=members_default,
                        help="membership table of build_bot_entities.py "
                             f"(default: {members_default})")
    parser.add_argument("--exclude", metavar="PARQUET", required=True,
                        help="excluded_attacks.parquet of exclude_mutual_attacks.py "
                             "--layout entity; these attacks are left out")


def population_sql(con, members, exclude):
    """Return a SELECT over the population rows of the sandwich table."""
    tables = {r[0] for r in con.execute(
        "SELECT table_name FROM information_schema.tables").fetchall()}
    for table in ("sandwiches", members):
        if table not in tables:
            raise SystemExit(f"required table missing: {table} "
                             "(see entities/build_bot_entities.py select)")
    path = exclude.replace("'", "''")
    cols = {r[0] for r in con.execute(
        f"DESCRIBE SELECT * FROM read_parquet('{path}')").fetchall()}
    if not {"front_tx", "back_tx", "pool"} <= cols:
        raise SystemExit(f"{exclude} lacks front_tx, back_tx, pool; pass the "
                         "excluded_attacks.parquet of the entity layout")
    con.execute(f"""CREATE OR REPLACE TEMP VIEW population_excluded AS
        SELECT DISTINCT {KEY} FROM read_parquet('{path}')""")
    return (f"SELECT s.* FROM sandwiches s SEMI JOIN {members} m USING ({KEY})"
            f" ANTI JOIN population_excluded x USING ({KEY})")
