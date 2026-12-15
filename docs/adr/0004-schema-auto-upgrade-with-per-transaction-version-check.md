---
status: superseded by ADR-0015
date: 2026-10-26
decision-makers: ppzxc
---

# 과거 스키마 업그레이드는 열 때 자동 수행하고 트랜잭션마다 버전을 확인했다

## Context and Problem Statement
당시에는 여러 프로세스가 같은 SQLite 파일을 공유한다고 보았다. 새 프로세스가 스키마를 올린 뒤 옛 프로세스가 옛 SQL을 실행하지 못하게 하려고, 열 때 자동 업그레이드와 모든 트랜잭션의 `user_version` 재확인을 선택했다. 열린 뒤 버전이 달라지면 해당 인스턴스를 영구 실패시켰다.

## Considered Options
* 열 때 자동 업그레이드와 트랜잭션별 버전 확인
* 운영자가 명시적으로 업그레이드
* 열 때만 버전 확인
* `smq_meta` 테이블에 버전 기록

## Decision Outcome

We chose option "열 때 자동 업그레이드와 트랜잭션별 버전 확인", because 별도 업그레이드 절차 없이 옛 프로세스도 멈출 수 있다고 판단했기 때문이다.

### Consequences

* Good, because 낮은 버전은 한 트랜잭션에서 업그레이드하고 높거나 무관한 파일은 거부했다.
* Bad, because 트랜잭션마다 버전을 읽는 비용과 영구 실패 상태가 필요했다.

### Confirmation

현재 `SqliteSchemaTest`는 자동 업그레이드, 상위·비-smq 파일 거부, 업그레이드 실패의 롤백을 확인한다. 트랜잭션별 버전 확인과 영구 실패는 제거되어 현재 검증 대상이 아니다.

## More Information

이 문서는 역사적 기록이다. 현재 결정은 [ADR-0015](0015-schema-is-upgraded-automatically-when-opened.md)를 따른다.
