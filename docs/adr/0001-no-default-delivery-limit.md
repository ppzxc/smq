---
status: accepted
date: 2026-10-26
decision-makers: ppzxc
---

# 최대 전달 횟수는 기본적으로 제한하지 않는다

## Context and Problem Statement
내구성 큐가 사용자 설정 없이 메시지를 버리면 안 된다. RabbitMQ 4.x 쿼럼 큐는 기본 20회 뒤 dead letter 대상이 없으면 폐기하지만, smq는 독이 든 메시지의 한도를 사용자가 명시하게 한다.

## Considered Options
* 기본 무제한, 한도 지정 시 dead letter 큐 필수
* 기본 20회, dead letter 큐가 없으면 폐기
* 기본 20회, dead letter 큐가 없으면 꺼낼 수 없는 상태로 보존

## Decision Outcome

We chose option "기본 무제한, 한도 지정 시 dead letter 큐 필수", because 소리 없는 유실보다 무한 재시도를 사용자가 설정으로 막는 편이 낫기 때문이다.

### Consequences

* Good, because 한도에는 항상 dead letter 목적지가 있어 초과 메시지를 보존할 수 있다.
* Bad, because 기본값에서는 독이 든 메시지가 계속 재전달된다. dead letter 큐가 없는 reject는 정산 전체를 실패시키고 메시지는 리스에 남는다.

### Confirmation

`SmqConformanceDeadLetterTest`를 `InMemorySmqDeadLetterTest`와 `SqliteSmqDeadLetterTest`가 실행해 기본 무제한, 한도와 dead letter 큐의 동시 지정, reject 실패와 리스 만료 뒤 원래 세 메시지가 두 번째 전달로 돌아오는 것을 확인한다.
