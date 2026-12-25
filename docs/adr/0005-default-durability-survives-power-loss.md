---
status: superseded by ADR-0014
date: 2026-11-03
decision-makers: ppzxc
---

# 과거 SQLite 기본 내구성은 전원 장애까지 견디는 POWER_LOSS였다

## Context and Problem Statement
당시 smq는 성공한 발행과 정산이 전원·OS 장애 뒤에도 남아야 한다고 보았다. 그래서 `Durability.POWER_LOSS`(`synchronous=FULL`)를 기본으로 하고, 애플리케이션 크래시만 견디는 `PROCESS_CRASH`(`NORMAL`)는 처리량을 택하는 사용자의 명시적 선택으로 뒀다.

## Considered Options
* 기본 `POWER_LOSS`, 명시적 `PROCESS_CRASH` 선택
* 기본 `PROCESS_CRASH`
* 옵션 없이 `FULL` 고정
* `FULL`/`NORMAL` 같은 pragma 이름 사용

## Decision Outcome

We chose option "기본 `POWER_LOSS`, 명시적 `PROCESS_CRASH` 선택", because 성공 응답 뒤의 유실을 기본 설정에서 허용하지 않고 약한 보장은 사용자가 처리량과 교환해 고르게 하려 했기 때문이다.

### Consequences

* Good, because 저장 장치가 fsync를 지키면 확인된 발행과 정산이 전원·OS 장애 뒤에도 남는다.
* Bad, because 커밋마다 fsync하므로 처리량이 장치 성능에 크게 좌우된다.

### Confirmation

당시 `SqliteStorageTest`가 `POWER_LOSS`의 `FULL` 설정을 확인했다. 이 수준과 시험은 [ADR-0027](0027-durability-is-fixed-to-process-crash.md)에서 삭제했다. 실제 전원 차단 시험은 자동화한 적이 없다.

## More Information

이 문서의 `POWER_LOSS` 기본값은 역사적 결정이다. [ADR-0014](0014-default-durability-survives-process-crash.md)가 기본값을 바꿨고, 현재 결정은 [ADR-0027](0027-durability-is-fixed-to-process-crash.md)을 따른다.
