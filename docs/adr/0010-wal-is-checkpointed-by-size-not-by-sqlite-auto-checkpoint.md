---
status: superseded by ADR-0017
date: 2026-12-02
decision-makers: ppzxc
---

# WAL은 자동 체크포인트 대신 smq가 크기로 되감는다

## Context and Problem Statement

여러 프로세스가 같은 SQLite 파일을 읽고 쓰면 겹치는 읽기 연결 때문에 자동 체크포인트(PASSIVE)가 WAL을 되감지 못해 `smq.db-wal`이 끝없이 자랐다(#102).

## Considered Options

* 자동 체크포인트 유지 또는 주기적 PASSIVE 호출
* 한도를 넘으면 `TRUNCATE`로 파일을 0으로 줄임
* `RESTART`를 크기만 보고 매번 실행
* 8MB `RESTART` + 되감은 크기 기억 + salt로 중복 건너뜀

## Decision Outcome

We chose option "8MB `RESTART` + 되감은 크기 기억 + salt로 중복 건너뜀", because 자동 체크포인트는 되감을 수 없었고, `TRUNCATE`는 파일을 줄인 뒤 쓰기마다 다시 늘려 처리량을 크게 떨어뜨렸다. 크기 기억으로 8커밋마다의 헛된 체크포인트를 막았고, 헤더 salt로 다른 연결의 되감기를 알아채 중복을 건너뛰었다.

### Consequences

* Good, because WAL을 한도 근처로 묶었고 처리량 회귀는 당시 회귀 임계값 안에 들었다.
* Bad, because 커밋 경로에 50ms `busy_timeout` 체크포인트와 salt 판정이 붙었고, 수치는 구 하네스와 다중 프로세스 전제에 맞춘 것이다.

### Confirmation

당시 측정은 현재 성능 하네스로 재현되지 않는다. 현재 단일 연결의 WAL 한도 되감기와 커밋 뒤 오류 처리는 `TransactionExecutorTest`, `CheckpointFailuresTest`가 확인한다.

## More Information

[ADR-0017](0017-wal-is-rewound-by-smq-by-size.md)이 단일 연결과 fsync 빈도를 근거로 다시 정했다. [ADR-0012](0012-single-jvm-only-enforced-by-lock-file-and-exclusive-mode.md) 이후 #126에서 salt 감지와 50ms 대기를 제거했다. 원 측정은 #102와 구 하네스 기록에 있다.