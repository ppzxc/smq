---
status: accepted
date: 2026-12-02
decision-makers: ppzxc
---

# SQLite 저장소는 한 JVM만 열고 락 파일과 EXCLUSIVE로 강제한다

## Context and Problem Statement

smq는 한 JVM용 로컬 큐인데 다중 프로세스 공유가 지원되는 것처럼 문서·테스트·벤치마크에 쌓여 있었다. #119에서 `POWER_LOSS` 다중 프로세스 쓰기가 굶고 약 25초 뒤 `SQLITE_BUSY`로 실패했다. 한 JVM의 자바 lock 직렬화에는 이 기아가 없으므로 지원 범위를 한 JVM으로 되돌린다.

## Considered Options

* DB 옆 락 파일의 OS 배타 락 + `locking_mode=EXCLUSIVE`
* 락 파일만
* `EXCLUSIVE`만
* DB 파일 자체에 `FileChannel` 락
* BUSY 재시도 또는 재시도 사이 lock 해제

## Decision Outcome

We chose option "DB 옆 락 파일의 OS 배타 락 + `locking_mode=EXCLUSIVE`", because 락 파일은 다른 프로세스와 같은 JVM 중복 열기를 기다리지 않고 `StorageLockedException`으로 알리고, `EXCLUSIVE`는 락 파일을 모르는 외부 도구의 간섭까지 막기 때문이다. 락은 DB가 아닌 `<DB 파일명>.lock`에 걸고 존재가 아니라 OS 락으로 판단한다. `busy_timeout`은 0이고 BUSY를 재시도하지 않는다. `0.1.0-SNAPSHOT`부터 호환을 깬다.

### Consequences

* Good, because 미지원 사용이 즉시 실패하고 죽은 프로세스의 락은 OS가 푼다.
* Bad, because smq가 연 동안 외부 도구로 읽을 수 없어 디버깅은 스냅샷 API(ADR-0013)에 기댄다. 둘째 프로세스를 쓰던 사용자는 업그레이드할 수 없고, Windows 검증 조건은 "NTFS에서 거부"로 바뀐다. WSL `/mnt/c`·네트워크 FS는 지원 밖이다.

### Confirmation

`SqliteSingleProcessLockTest`가 중복 열기, 외부 도구 잠금·읽기 거부, 락 파일 잔존 후 재열기와 `-shm` 잔존을 확인한다. `SqliteCrossProcessLockTest`가 다른 JVM 거부와 종료 후 재열기를 확인한다.

## More Information

다중 프로세스를 전제한 ADR-0004·0006·0007·0009·0010의 해당 부분을 대체한다. #126에서 BUSY 재시도·트랜잭션마다의 버전 확인·salt 감지를 제거했고, lock 대기 한정과 `lockWaitFloor`는 남겼다.