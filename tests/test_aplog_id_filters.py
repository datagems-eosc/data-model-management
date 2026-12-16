"""The AP log search's userId, datasetId and fileObjectId filters.

Each value reaches the Cypher query as a double-quoted Cypher string, with
the characters Cypher treats as special escaped, whatever the value holds.
"""

from dmm_api.resources.dataset import get_aps

MATCH = (
    " MATCH (u:User)-[:request]->(t:Task)-[:is_accomplished_by]->"
    "(ap:Analytical_Pattern) "
)
RETURN = "RETURN DISTINCT ap, u, t ORDER BY ap.startTime DESC"
AWKWARD = "a\"b\\c'd"
AWKWARD_CYPHER = '"a\\"b\\\\c\'d"'


def test_user_ids_are_cypher_strings():
    assert get_aps(userId=["u1", AWKWARD]) == (
        MATCH + f'WHERE u.id IN ["u1", {AWKWARD_CYPHER}] ' + RETURN
    )


def test_dataset_ids_are_cypher_strings():
    query = get_aps(datasetId=["d1", AWKWARD])
    clause = f'WHERE ds.id IN ["d1", {AWKWARD_CYPHER}]'
    assert query.count(clause) == 2
    assert query.count("ds.id IN") == 2


def test_file_object_ids_are_cypher_strings():
    query = get_aps(fileObjectId=["f1", AWKWARD])
    clause = f'WHERE fo.id IN ["f1", {AWKWARD_CYPHER}]'
    assert query.count(clause) == 1
    assert query.count("fo.id IN") == 1
