# Attempt 11 remediation (not a reviewer verdict)

Base: `5979e735373fe0dec6b4a7e0b2e01a897f2645e9`. Local HEAD: `61f85a27751112b992822588b577450a1770b8cf`.
The fixed candidate includes uncommitted changes. SHA-256 of `git diff --binary --full-index` against the base,
limited to `core` and `cognitive`: `4E242C68DD48E613974F90D1378C796431EDB876BE4C363D6A0E9E561B99002C`.
This record supplements the original six reports without changing their verdicts.

| Report and findings | Resolution |
| --- | --- |
| 5:1 | Queue two prefetched futures on a controlled executor, close the owner, then release both. Neither handler starts. Bypassing admission in a separate build caused the test to fail because no cancellation was thrown. Production dispatch still uses the global execution context. |
| 5:2 | Ran both HTTP transformer suites, Spark job-group cancellation with and without active requests, bounded retry at both concurrency settings, legacy OpenAI attachment cases, and the Python CU cancellation regression. The Python process verified that the locally generated wrapper and candidate JARs were loaded. |
| 2:1, 5:9, 6:1 | Documented the two compatibility forwarders rather than inventing a deprecation version. Verified companion JVM descriptors `()Lscala/Option;` and `()Z`. |
| 2:2, 5:3 | The owner supplies registration behavior and its optional bounded scope. Added a positive child-detachment assertion, alongside coverage for retaining a child that failed to drain. |
| 2:3 | Record native thread startup exhaustion, continue signalling/draining children, then throw the original `OutOfMemoryError` from close. The synthetic failure test checks identity and child interruption. |
| 2:4, 5:7 | Descendants inherit the root drain budget; nested cleanup still respects its previously started deadline. Tests can use shorter budgets without changing the five-second production default. |
| 5:4, 5:8 | Exercise both timer and watch, count aborts and releases, identify early close explicitly, and check exactly one callback when the scheduler runs inline during registration. |
| 5:5, 5:6 | Assert original transport-cause identity for both DNS cancellation and thread interruption; use `HandlingUtils.bounded` outside a scope to prove the first cancelled send is not retried. |
| 6:2-5 | Distinguish scope closure from Spark task completion, preserve task kill reasons, identify the signalling step or outstanding async work, document the iterator close contract, and name interrupted-wait retries explicitly. |

Local validation: 213 Scala integration/regression cases passed (89 core/HTTP, 2 AI prompt cancellation,
1 AI preflight, 64 legacy OpenAI attachment, 51 CU submission/throttling, 3 deadline, 3 Fabric refresh).
After tightening test assertions, reran the 31 `VerifyClients` and 51 CU submission/throttling tests plus
2 additional no-replay cases; all passed. Root main/test scalastyle and compilation passed.
The PySpark CU job-cancellation test passed all six scenario/interrupt combinations. No cases were skipped.

No Azure CI, push, or new reviewer verdict is implied by these fixes.
