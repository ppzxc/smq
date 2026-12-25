---
status: accepted
date: 2026-12-02
decision-makers: ppzxc
---

# 단건 처리량은 준비한 문장을 재사용해 높인다

## Context and Problem Statement
`PreparedStatement` 준비·해제 비용이 SQLite 단건 발행·꺼내기·정산 시간을 키웠다. API, 내구성, 트랜잭션과 fsync 횟수는 유지하면서 CPU 비용을 줄여야 했다.

연결 하나를 락으로 직렬화하므로 SQL별 문장을 캐시할 수 있다. 과거 측정에서는 39~53% 향상으로 목표 20%를 넘었다.

## Considered Options
* 연결별 준비한 문장 캐시
* 리스 토큰을 난수로 생성
* 적응형 `anyReady` 사전 확인 생략
* `readOptions`와 `requireQueue` 조회 병합
* `synchronous` 하향 또는 커밋 미루기
* 그룹 커밋·WAL2·`BEGIN CONCURRENT`·원자적 쓰기
* 꺼내기와 정산을 합친 새 API

## Decision Outcome

We chose option "연결별 준비한 문장 캐시", because 의미론과 쓰기 횟수를 유지한 채 세 연산 비용을 가장 크게 줄였기 때문이다.

### Consequences

* Good, because 트랜잭션·fsync·공개 API·저장소 SPI가 그대로이고 처리량만 오른다.
* Bad, because 호출자가 `ResultSet`을 닫아야 하며 fsync가 지배적인 장치에서는 향상 폭이 작다.

### Confirmation

`StatementCachingConnectionTest`가 문장 재사용, 캐시 우회, 종료 시 정리를 확인한다. 처리량 수치는 과거 수동 측정이며 현재 벤치마크 하네스는 없다.

## More Information

난수 토큰은 유일성 보장을 약화시키고, 확인 생략·조회 병합은 이득이 작았다. 새 API·그룹 커밋류는 범위를 벗어났다. 그룹 커밋은 나중에 [ADR-0028](0028-concurrent-operations-share-one-commit.md)이 들였다.

[ADR-0012](0012-single-jvm-only-enforced-by-lock-file-and-exclusive-mode.md) 이후 4프로세스 측정은 제거됐고 문장 캐시 결정은 유지된다.
