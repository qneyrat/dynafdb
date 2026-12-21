"""Stand-in for the Cassandra driver, imported by the Alternator harness to
look up a CQL role and its salted hash, used as access key and secret. The
stub answers role "cassandra" with hash "x": DynamoDB Local only accepts
alphanumeric access keys, and dynafdb runs without authentication."""
