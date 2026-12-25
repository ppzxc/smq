---
status: accepted
date: 2026-12-07
decision-makers: ppzxc
---

# 꺼내기 wait는 자바 lock 획득 대기를 한정한다

## Context and Problem Statement

`wait`는 lock 획득만 한정하고 lock 뒤의 SQL 실행·파일 I/O·커밋은 한정하지 않는다. ADR-0012 이후 실행 중 `SQLITE_BUSY`는 재시도하지 않고 `busy_timeout`은 0이다. `wait=0` 동시 꺼내기가 정상 직렬화도 못 기다려 메시지가 있는데 빈 청크를 돌려주므로 하한이 필요했다.

## Considered Options

* `Storage`의 `default pull` 오버로드로 lock 대기만 한정
* 전부 직렬로 막고 문서에만 밝힘
* 스레드 로컬 마감 또는 기존 SPI 시그니처 변경
* 대기 읽기와 `close()`를 lock 밖으로 이동
* 최근 트랜잭션 시간 기반 적응형 하한

## Decision Outcome

We chose option "`Storage`의 `default pull` 오버로드로 lock 대기만 한정", because 다른 저장소와 계약 스위트를 건드리지 않고, 만료는 빈 청크로, lock 대기 인터럽트는 `InterruptedException`으로 처리할 수 있어서다. 선언·발행·정산·연장·`close()`는 직렬로 둔다. SQLite 하한은 기본 100ms이며 `Smq.SqliteBuilder.lockWaitFloor(Duration)`로 0 이상만 바꾼다. 이 하한은 SQLite 전용이고 인메모리에는 없다. 열린 뒤 BUSY는 `SmqStorageException`이고 쓰기는 `BEGIN IMMEDIATE`로 시작한다.

### Consequences

* Good, because `wait`가 lock 대기를 제한하고 `wait=0` 동시 꺼내기도 정상 직렬화를 기다린다.
* Bad, because lock을 못 얻으면 메시지가 있어도 빈 청크가 나올 수 있다. 체크포인트 fsync나 느린 장치에서는 특히 그렇다(#149).

### Confirmation

`DeadlineTest`가 하한을, `SqliteSmqTest`가 `lockWaitFloor(0)` 동시 꺼내기를, `StorageContractSqliteTest`가 인터럽트와 만료 뒤 빈 결과를 확인한다.

## More Information

[ADR-0028](0028-concurrent-operations-share-one-commit.md) 이후 `wait`는 lock 획득이 아니라 연산이 돌기 시작할 때까지의 대기를 한정한다. 다른 호출자가 이미 돌리기 시작한 꺼내기는 함께 실린 연산의 커밋까지 기다려 결과를 돌려준다. 하한과 만료·인터럽트 처리는 그대로다.

이 결정은 [ADR-0009](0009-pull-wait-bounds-lock-and-busy-wait.md)를 대체한다. 다중 프로세스 대안은 ADR-0012 이후 해당 없다. `lockWaitFloor`는 0.0.1 공개 API 호환을 위해 빌더에 유지한다([ADR-0023](0023-public-api-breaking-changes-require-approval.md)).