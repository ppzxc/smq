---
status: accepted
date: 2026-11-05
decision-makers: ppzxc
---

# WAL은 smq가 크기를 보고 되감는다

## Context and Problem Statement

`PROCESS_CRASH`에서는 fsync가 체크포인트에 실려 체크포인트 빈도가 처리량을 좌우한다. ADR-0010의 여러 연결 전제는 단일 연결 전환(ADR-0012)으로 사라졌지만, 기본 내구성이 `PROCESS_CRASH`인 지금(ADR-0014) fsync를 줄일 이유는 남는다.

## Considered Options

* SQLite 자동 체크포인트
* smq 크기 기반 되감기

## Decision Outcome

We chose option "smq 크기 기반 되감기", because 기본 auto는 느렸고 8~12MB auto도 처리량·WAL 기준을 만족하지 못했다. 8커밋마다 WAL 크기를 확인해 8MB 이상이고 기억한 직전 되감기 뒤 크기보다 클 때만 `wal_checkpoint(RESTART)`를 걸고, 되감은 뒤 크기를 `journal_size_limit`인 12MB로 상한해 기억한다.

체크포인트는 커밋 확정 뒤 같은 연결·lock에서 수행한다. 커밋된 연산을 실패로 올리면 재시도 중복이 생기므로 BUSY를 포함한 실패는 삼키고 경고만 남기며 다음 확인에서 다시 시도한다.

### Consequences

* Good, because fsync를 줄여 처리량을 얻고 WAL은 대략 한도와 확인 주기 분량으로 묶인다.
* Bad, because 되감기는 파일을 줄이지 않고 실패가 이어지면 WAL이 더 자란다. `RESTART`는 측정상 최대 71ms였지만 느린 장치에서는 꺼내기 lock 대기 하한 100ms를 넘길 수 있다.

### Confirmation

`TransactionExecutorTest`가 WAL 증가·되감기·재시도·경고 억제를, `TransactionExecutorEdgeTest`가 임계값·기억한 크기·BUSY·런타임/`Error` 실패를 검증한다. `CheckpointFailuresTest`는 크기 읽기와 실패 분류를 다룬다. 처리량 이득과 71ms는 자동 테스트가 아니라 #139·#149 측정이다.

## More Information

이 ADR은 ADR-0010을 대체한다. 자동 체크포인트 조사는 #139·#149에 남긴다.