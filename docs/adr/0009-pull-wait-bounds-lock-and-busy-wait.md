---
status: superseded by ADR-0016
date: 2026-11-05
decision-makers: ppzxc
---

# 꺼내기 wait는 lock과 BUSY 대기를 한정한다

## Context and Problem Statement

다른 프로세스가 SQLite 쓰기 락을 쥐면 driver의 `busy_timeout` 5초와 재시도 5회가 자바 lock을 쥔 채 최대 약 25초 걸렸다(#68). 같은 프로세스의 모든 호출이 막혔고, 열기도 짧은 재시도로는 BUSY를 견디지 못했다(#114).

## Considered Options

* 꺼내기 `wait`가 lock과 BUSY 대기를 한정
* 전부 직렬로 막고 문서에만 밝힘
* 재시도 사이에 자바 lock을 놓음 — 실측에서 더 나빠 기각(#119)
* `busy_timeout`을 남은 시간으로 줄임

## Decision Outcome

We chose option "꺼내기 `wait`가 lock과 BUSY 대기를 한정", because 큐 의미와 단일 연결 구조를 유지하면서 짧은 `wait`를 지킬 수 있었기 때문이다. lock을 얻지 못하거나 BUSY 뒤 마감이 지나면 빈 청크를 돌려주고, 열기는 총 30초 지수 백오프로 재시도했다.

### Consequences

* Good, because 짧은 `wait`가 동작하고 BUSY 실패는 롤백되어 안전했다.
* Bad, because driver 대기는 끊을 수 없어 최악은 `wait`에 5초를 더한 값이었다. 단일 JVM 전환 뒤에는 불필요해졌다.

### Confirmation

이 재시도는 현재 코드와 자동 테스트에 없다. 현재 lock 대기 한정은 ADR-0016과 `DeadlineTest`, `StorageContractSqliteTest`가 확인한다.

## More Information

[ADR-0016](0016-pull-wait-bounds-the-java-lock-wait.md)이 대체한다. [ADR-0012](0012-single-jvm-only-enforced-by-lock-file-and-exclusive-mode.md) 이후 #126에서 BUSY 재시도와 열기 재시도를 제거했다.