---
status: superseded by ADR-0027
date: 2026-11-03
decision-makers: ppzxc
---

# SQLite 저장소의 기본 내구성 수준은 프로세스 크래시까지 견딘다

## Context and Problem Statement

`POWER_LOSS`는 쓰기마다 fsync해 처리량이 저장 장치에 묶인다. 쓰기 캐시가 없는 환경에서는 기본 단건이 수십 msg/s까지 떨어졌다. 전원·OS 장애 보장은 장치와 OS가 fsync를 지켜야 하므로 smq 혼자 지킬 수 없다. 그래서 기본값은 smq가 지킬 수 있는 프로세스 크래시까지로 둔다.

## Considered Options

* 기본 `PROCESS_CRASH`, 필요 시 `POWER_LOSS` 선택
* 기본 `POWER_LOSS` 유지(ADR-0005)
* `POWER_LOSS`를 유지하되 전원·OS 장애는 보장하지 않는다고만 공지
* 성능 하한을 `PROCESS_CRASH` 기준으로 이동

## Decision Outcome

We chose option "기본 `PROCESS_CRASH`, 필요 시 `POWER_LOSS` 선택", because 기본 처리량을 fsync 속도에 묶지 않고 성공 응답의 보장을 정직하게 밝히기 위해서다. 전원·OS 장애까지 필요한 사용자는 `synchronous=FULL`을 고르며, 그 보장도 장치가 fsync를 지킬 때만 성립한다. 기본값 변경은 `0.1.0`의 호환 파괴 변경으로 알리고, 성능 하한은 `POWER_LOSS` 기준으로 유지하기로 했다.

### Consequences

* Good, because 기본 처리량이 fsync 속도에 묶이지 않고 성공한 발행·정산은 프로세스가 죽어도 남는다.
* Bad, because 전원·OS 장애 때는 마지막 커밋이 롤백될 수 있다. 기존 사용자는 `POWER_LOSS`를 명시해야 한다.

### Confirmation

당시 `SqliteSmqTest`가 기본 `PROCESS_CRASH`를, `SqliteStorageTest`가 `synchronous` 값(FULL/NORMAL)을, `SqliteSigkillTest`가 SIGKILL 뒤 응답받은 발행의 생존을 확인했다. 전원·OS 장애와 장치 fsync는 자동 검증하지 않았고, 성능 하한을 재는 하네스도 없었다.

## More Information

이 결정은 [ADR-0005](0005-default-durability-survives-power-loss.md)를 대체한다. `POWER_LOSS` 선택은 더 이상 없다. 현재 결정은 [ADR-0027](0027-durability-is-fixed-to-process-crash.md)을 따른다.