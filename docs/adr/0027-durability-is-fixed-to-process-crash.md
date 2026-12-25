---
status: accepted
date: 2026-12-25
decision-makers: ppzxc
---

# 내구성은 프로세스 크래시까지로 고정하고 옵션을 없앤다

## Context and Problem Statement

[ADR-0014](0014-default-durability-survives-process-crash.md)는 기본값을 `PROCESS_CRASH`로 낮추고 `POWER_LOSS`를 선택지로 남겼다. 전원·OS 장애에서 살아남는지는 장치와 OS가 fsync를 지키는지에 달려 있어 smq가 보장할 수 없고, 자동 검증도 없다. smq는 이 장애를 지원 범위에서 뺀다. 그러면 지원하는 수준이 하나뿐이라 고를 것이 없다.

## Considered Options

* 옵션을 없애고 `synchronous=NORMAL`로 고정
* 옵션을 `@Deprecated`로 표시하고 남김
* 기본 `PROCESS_CRASH`와 `POWER_LOSS` 선택 유지(ADR-0014)
* 옵션을 없애고 `synchronous=OFF`로 고정

## Decision Outcome

We chose option "옵션을 없애고 `synchronous=NORMAL`로 고정", because 지원하는 수준이 하나이고 `0.1.0`이 이미 `0.0.1`과의 호환을 깨므로 폐기 예정 기간을 둘 이유가 없기 때문이다. 공개 타입 `Durability`와 `Smq.SqliteBuilder.durability(...)`를 삭제한다.

성공한 발행과 정산은 프로세스가 죽어도 남는다. 전원 또는 OS 장애가 나면 가장 최근 커밋을 잃을 수 있으며, smq는 이 경우를 보장하지 않는다.

`synchronous=OFF`는 쓰지 않는다. 짧은 로컬 측정(4초씩 두 번)에서 처리량이 19~46% 높았지만, OS 장애나 전원 장애가 나면 최근 커밋만 잃는 것이 아니라 데이터베이스 파일 전체가 손상될 수 있다.

### Consequences

* Good, because 보장이 하나라 사용자가 고를 것이 없고, 문서와 테스트가 지원하지 않는 수준을 다루지 않는다.
* Bad, because `0.0.1`의 기본값은 `POWER_LOSS`였으므로 업그레이드하면 보장이 약해지고 되돌릴 옵션이 없다. 릴리스 노트에 이 사실을 적어야 한다. `durability(...)`를 부르는 코드는 컴파일되지 않는다.

### Confirmation

`SqliteStorageTest.connectionUsesNormalSynchronousMode`가 연결의 `synchronous` 값이 1(NORMAL)인지 확인한다. `SqliteSigkillTest`가 SIGKILL 뒤 응답받은 발행과 정산이 남는지 확인한다. 전원·OS 장애는 시험하지 않는다.

## More Information

이 결정은 ADR-0014를 대체한다. 릴리스 노트에 적을 문구는 `docs/verification/release-0.1.0.md`의 지원 범위에 있다. `synchronous=OFF` 측정은 짧은 로컬 실행이라 크기만 가늠하는 값이며 기준선이 아니다.
