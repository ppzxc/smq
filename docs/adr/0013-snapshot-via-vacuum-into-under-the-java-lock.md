---
status: superseded by ADR-0039
date: 2026-12-07
decision-makers: ppzxc
---

# 스냅샷은 자바 락을 쥔 채 VACUUM INTO로 만든다

## Context and Problem Statement

ADR-0012의 `locking_mode=EXCLUSIVE` 때문에 smq가 열려 있는 동안 외부 SQLite 도구가 DB를 읽을 수 없다. 디버깅과 백업을 위해 실행 중에도 일관된 사본을 만드는 `Smq.snapshot(Path)`가 필요하다(#127).

## Considered Options

* 자바 lock을 쥔 채 임시 파일 `VACUUM INTO` + 하드 링크
* `ATOMIC_MOVE`로 이동 — 대상을 조용히 덮어씀
* 두 번째 읽기 전용 연결 — `EXCLUSIVE`와 충돌
* 대상에 바로 `VACUUM INTO` — 실패하면 불완전한 파일이 남음

## Decision Outcome

We chose option "자바 lock을 쥔 채 임시 파일 `VACUUM INTO` + 하드 링크", because `VACUUM`은 트랜잭션 안에서 돌 수 없고 lock을 쥤 때만 사본이 한 커밋 시점과 일치하며, `link(2)`는 대상이 있으면 원자적으로 `EEXIST`로 실패해 덮어쓰지 않기 때문이다. 대상이 이미 있으면 시작 전에 실패하고, 실행 중인 DB·`-wal`·락 파일과 같은 경로는 거부하며 부모 디렉터리는 만들지 않는다.

### Consequences

* Good, because 스냅샷은 WAL이 합쳐진 완전한 단일 파일이고 락 파일을 만들지 않는다. 스냅샷 뒤에도 같은 `Smq`로 연산을 이어갈 수 있다.
* Bad, because 스냅샷 동안 모든 큐 연산이 DB 크기에 비례해 멈춘다. 하드 링크 미지원 파일시스템에서는 폴백 없이 실패하고 권한은 POSIX에서 0600이다. 디스크 여유 공간은 미리 검사하지 않고 큰 DB의 멈춤 시간은 재지 않았다.

### Confirmation

`SqliteSnapshotTest`가 사본의 무결성·메시지 보존, 기존 대상 보존, DB/WAL/락 파일 경로 거부, 임시 파일 정리, 스냅샷 뒤 연산을 확인한다. `SqliteSnapshotConcurrencyTest`가 스냅샷 중 발행과 `close()`를 확인한다. 큰 DB의 정지 시간은 자동 측정하지 않는다.

## More Information

ADR-0012의 `EXCLUSIVE` 잠금이 만든 제약을 전제로 한다. `Smq.snapshot(Path)`는 0.0.1 호출 호환을 위해 기본 메서드로 추가했다(ADR-0023). [ADR-0039](0039-snapshot-copies-in-steps-and-runs-other-operations-between-them.md)가 이 결정을 대체한다.