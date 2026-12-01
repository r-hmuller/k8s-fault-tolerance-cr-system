# 06. Literature

References related to the designs discussed. The "Verified" column says what was
confirmed by web search in the session (existence, authors, venue) and what was
cited from memory. I did not search for work specific to a proxy interceptor with
CRIU and replay; **I claim neither novelty nor the absence of such work**.

## Rollback-recovery and message logging (the system's framework)

| Reference | Relevance | Verified |
|---|---|---|
| Elnozahy, Alvisi, Wang, Johnson. [*A Survey of Rollback-Recovery Protocols in Message-Passing Systems*](https://www.doi.org/10.1145/568522.568525). ACM Computing Surveys 34(3), 375 to 408, 2002 | Taxonomy: coordinated/uncoordinated checkpointing, pessimistic/optimistic/causal logging; the concept of a *determinant* | Yes (existence, authors, scope) |
| Alvisi, Marzullo. [*Message Logging: Pessimistic, Optimistic, Causal, and Optimal*](https://cs.utexas.edu/~lorenzo/papers/tse.pdf). IEEE TSE 24(2), 149 to 159, 1998 | Specifies the "no orphan processes" property and how each protocol class obtains it; the basis of the orphan gap in [05](05-replay-order.md) | Yes |
| Strom, Yemini. [*Optimistic Recovery in Distributed Systems*](https://www.doi.org/10.1145/3959.3962). ACM TOCS 3(3), 204 to 226, 1985 | Optimistic recovery; the piecewise-determinism assumption is attributed to them in later work | Existence and data: yes. **The exact wording of the assumption in the original paper was not confirmed** (the search only returned the first pages) |
| Johnson, Zwaenepoel. *Sender-Based Message Logging*. FTCS-17, 1987 | Sender-side logging, as the interceptor does | **No** (memory) |
| Elnozahy, Zwaenepoel. *Manetho*. IEEE Trans. Computers, 1992 | Causal logging, piggybacked determinants | **No** (memory) |

## Deterministic replay in concurrent servers

| Reference | Relevance | Verified |
|---|---|---|
| Guo, Hong, Yang, Zhou, Zhou, Zhuang. [*Rex: Replication at the Speed of Multi-core*](https://microsoft.com/en-us/research/?p=166605). EuroSys 2014 (DOI 10.1145/2592798.2592800) | The primary executes concurrently and records the partial order of synchronization events; replicas reproduce it. The closest analogue of recording the determinant (the apply order) | Yes (summary and venue). A review cited in the results notes the paper gives no guarantee for secondaries beyond eventual convergence |
| Kapritsos, Wang, Quéma, Clement, Alvisi, Dahlin. [*All about Eve: Execute-Verify Replication for Multi-Core Servers*](https://www.usenix.org/biblio/all-about-eve-execute-verify-replication-multi-core-servers). OSDI 2012 | The "execute then verify" alternative: execute in parallel, compare results and, if they differ, roll back and re-execute serially in an agreed order | Yes, at abstract level; the full paper was not opened |
| Thomson, Diamond, Weng, Ren, Shao, Abadi. [*Calvin: Fast Distributed Transactions for Partitioned Database Systems*](https://www.cs.princeton.edu/courses/archive/fall19/cos418/papers/calvin.pdf). SIGMOD 2012; journal version in ACM TODS 39(2), 2014 | The "order first, then execute" alternative: agree on a global order and execute deterministically. Corresponds to the option of serializing in the interceptor | Yes. Note: the SIGMOD 2012 title is the one above; the longer title (*Fast Distributed Transactions and Strongly Consistent Replication for OLTP Database Systems*) belongs to the TODS version |
| Malviya, Weisberg, Madden, Stonebraker. *Rethinking main memory OLTP recovery*. ICDE 2014, 604 to 615 ([DOI 10.1109/ICDE.2014.6816685](https://doi.org/10.1109/ICDE.2014.6816685)) | *Command logging* (VoltDB): checkpoint plus a command log re-applied after the failure. It works because execution per partition is serial and deterministic; it is the most direct architectural relative | Yes (bibliographic record); full text not opened |

## Verification tools (cited from general knowledge)

- Porcupine (linearizability checker in Go) and Jepsen. **Not verified in this
  session**; check version and license before adopting.

## A note on usage

The principle of recording the delivery order is central to the field (determinants,
the 2002 survey). Rex is the closest modern work to what `X-Apply-Order` does, but
it addresses replication, not checkpoint/restore with a proxy. None of these papers
validates the system in this repository.
