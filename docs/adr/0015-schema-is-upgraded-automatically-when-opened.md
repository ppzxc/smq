---
status: accepted
date: 2026-11-05
decision-makers: ppzxc
---

# SQLite 스키마는 열 때 자동으로 업그레이드한다

## Context and Problem Statement

SQLite 파일은 smq 전용이다. 스키마가 바뀌어도 별도 절차 없이 열 수 있어야 하고, 다른 파일이나 더 새로운 스키마는 거부해야 한다. ADR-0004는 다중 프로세스 공유를 보고 트랜잭션마다 버전을 확인했지만, ADR-0012가 한 JVM만 열게 하면서 전제가 사라졌다.

## Considered Options

* `application_id`/`user_version`을 쓰고 열 때 자동 업그레이드
* 명시적 업그레이드 명령이나 빌더 옵션 요구
* `smq_meta` 테이블에 버전 기록
* 트랜잭션마다 버전 확인

## Decision Outcome

We chose option "`application_id`/`user_version`을 쓰고 열 때 자동 업그레이드", because 사용자가 절차를 하나 더 알 필요가 없고 헤더 필드는 트랜잭션과 함께 원자적으로 바뀌기 때문이다. `application_id`에 smq 상수를, `user_version`에 스키마 버전을 두고, 낮으면 `BEGIN IMMEDIATE` 안에서 다시 읽고 올린다. 높거나 smq 파일이 아니면 `IncompatibleStorageException`으로 거부하고, 버전은 열 때 한 번만 확인한다.

### Consequences

* Good, because 업그레이드가 한 트랜잭션에서 끝나 실패하면 롤백되고 트랜잭션마다 버전을 읽는 비용과 옛 프로세스 영구 실패 상태가 사라졌다.
* Bad, because 새 스키마 파일은 옛 라이브러리가 열 수 없고, 닫혀 있는 동안 외부 도구가 바꾼 스키마는 다음 열기에서야 잡힌다. 실행 중 안전은 락 파일과 `EXCLUSIVE`에 기댄다.

### Confirmation

`SqliteSchemaTest`가 v1→v2 업그레이드, 실패 롤백, 높은 버전·다른 표식·비-SQLite 파일 거부를 확인한다. `SqliteSchemaModuleTest`가 헤더 표식과 단일 트랜잭션 업그레이드를 확인한다.

## More Information

이 결정은 [ADR-0004](0004-schema-auto-upgrade-with-per-transaction-version-check.md)를 대체한다. 트랜잭션마다의 버전 확인과 영구 실패 상태는 #126에서 제거했고, 열 때 판정·업그레이드·거부 규칙은 유지한다.