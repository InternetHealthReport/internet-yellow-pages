# Internet Security & Society at Georgia Tech -- https://github.com/ISS-GT

## `prefix2org.py`

[Prefix2Org](https://github.com/ISS-GT/Prefix2Org) maps routed IP prefixes to the
organizations holding the corresponding address space according to Whois: the *Direct
Owner* (DO), which received the covering block from an RIR, and the *Delegated
Customers* (DC), to which (parts of) this block were further delegated. Different names
of the same Direct Owner are grouped into clusters.

The dataset is published monthly. The crawler imports the latest snapshot.

### Graph representation

#### Whois prefixes

The prefixes of this dataset are derived from Whois, so they are neither BGP prefixes
nor RIR prefixes and are represented by `WhoisPrefix` nodes. Each prefix, as well as its
Direct Owner prefix, is connected to the Direct Owner. Delegated Customer prefixes are
connected to the corresponding Delegated Customer. The `role` property of the
`MANAGED_BY` relationship distinguishes Direct Owners (`direct_owner`) from Delegated
Customers (`delegated_customer`). `allocation_type` is the Whois allocation type of the
Direct Owner / Delegated Customer prefix and `rir` the RIR the prefix belongs to.

```cypher
(:WhoisPrefix {prefix: '2803:57c0:16::/48'})-[:MANAGED_BY {role: 'direct_owner', allocation_type: 'ALLOCATED', rir: 'LACNIC'}]->(:Organization {name: 'JOFFRE NAVARRO'})
(:WhoisPrefix {prefix: '2803:57c0::/32'})-[:MANAGED_BY {role: 'direct_owner', allocation_type: 'ALLOCATED', rir: 'LACNIC'}]->(:Organization {name: 'JOFFRE NAVARRO'})
(:WhoisPrefix {prefix: '2803:57c0::/33'})-[:MANAGED_BY {role: 'delegated_customer', allocation_type: 'REALLOCATED', rir: 'LACNIC'}]->(:Organization {name: 'I-NET SOLUTIONS S.A.S.'})
```

A `WhoisPrefix` can have multiple `MANAGED_BY` relationships, e.g., if the Direct Owner
and Delegated Customer prefixes are equal.

The hierarchy between prefixes is not created by this crawler, but by the `ip2prefix`
postprocessing script, which links each prefix to its covering prefixes with `PART_OF`
relationships. To get the Direct Owners of a prefix and of its covering prefixes (the
RIRs are also Direct Owners of the blocks they manage):

```cypher
MATCH (:WhoisPrefix {prefix: '2803:57c0::/33'})-[:PART_OF*0..]->(do:WhoisPrefix)-[:MANAGED_BY {role: 'direct_owner'}]->(org:Organization)
RETURN do.prefix, org.name
```

#### Sibling organizations

Direct Owners that are in the same cluster, i.e., that represent the same organization
with different names, are connected with `SIBLING_OF` relationships.

```cypher
(:Organization {name: 'CHINANET jiangsu province network'})-[:SIBLING_OF]->(:Organization {name: 'CHINANET neimeng province network'})
```

### Notes

- The origin AS of the prefixes comes from BGP and is not imported.
- The dataset uses `NONE` as a placeholder for missing values. Entries without prefix or
  organization name are ignored and no `allocation_type` property is set if the
  allocation type is missing.

### Dependence

This crawler is not depending on other crawlers.
